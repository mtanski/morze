//! Thread-per-core multi-lane `lfsnode` metadata server.
//!
//! Each lane thread (`lfsnode-lane-{0..N-1}`) exclusively owns its own
//! `shinkansen::Session<BatchIoUring>`, `AsyncSnodeClient`, and
//! `BTreeMap<FsShardId, LsmShard>` where `shard_id % N == lane_id`.
//! Cross-lane requests forward over an `N x N` lock-free `rtrb` SPSC mesh.
//! One background `lfsnode-{id}-ctrl` thread handles `cnode` registration,
//! cluster map refreshes, and 2s shard lease renewals.

use std::cell::UnsafeCell;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cnode::map::ClusterMap;
use cnode::wire::Anchor;
use cnode::{ChunkId, CnodeCommand, KvOp, PoolId};
use morze_logging::{
    LaneLogger, LogFormat, LogLevel, LogOutput, LoggerConfig, LoggerSystem, TAG_LIFECYCLE,
};
use morze_lsm::LsmManifest;
use morze_snode_client::{
    AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOpId, AsyncSnodeOutcome, SnodeClientError,
    CODE_SEALED, CODE_STALE_EPOCH,
};
use rtrb::{Consumer, Producer, RingBuffer};
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{
    Event, HandlerOutcome, Reply, Request, RpcHandler, CODE_OVERLOADED,
};
use shinkansen::transport::Budget;

use crate::cnode_coord::CnodeCoordClient;
use crate::lsm_shard::{
    request_shard_id, select_child_shard_for_least_loaded_lane, LsmShard, ReplyTarget,
};
use crate::lsm_store::{LsmMetadataStore, LsmStoreConfig};
use crate::metrics::{spawn_metrics_http_with_options, LaneMetrics, MetricsRegistry};
use crate::model::FsError;
use crate::shard::ShardEngine;
use crate::shard_table::{self, FsShardId, InodeId};
use crate::snode_store::SnodeShardStore;
use crate::traits::CoordClient;
use crate::wire::{
    FsRequest, FsResponse, LfsNodeInfo, LfsStatus, ALL_LFS_FS_OPS, CODE_FS_ERR, CODE_NOT_OWNER,
    MORZE_PROTOCOL_VERSION, OP_LFS_STATUS,
};

const SERVER_FRAME_SIZE: usize = 65_507;
const DEFAULT_MAX_INFLIGHT: usize = 64;
const DEFAULT_MTU: usize = 4096;
const FOLLOW_INTERVAL: Duration = Duration::from_millis(500);
const FWD_RING_CAP: usize = 1024;
const CTRL_RING_CAP: usize = 256;
const LOAD_REPORT_INTERVAL: Duration = Duration::from_millis(500);
const MAX_PENDING_FWD_OUT: usize = 4096;
const MAX_NEXT_BATCH: usize = 1024;
const MAX_SNODE_INFLIGHT: usize = 512;
const DEDUPE_CACHE_CAP: usize = 65_536;
const DEFAULT_LEASE_TTL_MS: u64 = 30_000;

/// Compute lease renewal cadence from `lease_ttl_ms` (~TTL/3 with small
/// deterministic per-node jitter so nodes do not renew in lockstep).
fn lease_renew_interval_ms(lease_ttl_ms: u64, node_id: u64) -> u64 {
    let base = (lease_ttl_ms / 3).clamp(500, 15_000);
    let max_jitter = (base / 10).min(1_000);
    let jitter = if max_jitter > 0 {
        node_id.wrapping_mul(0x9e37_79b9_7f4a_7c15) % max_jitter
    } else {
        0
    };
    base.saturating_add(jitter)
        .min(lease_ttl_ms.saturating_div(2).max(500))
}

/// Bounded per-lane FIFO idempotency cache for mutating metadata RPCs.
/// Keyed by `(shard_id, request_id)` (`request_id == 0` is never cached).
/// Also tracks in-flight `(shard_id, request_id)` pairs so concurrent retries
/// are rejected with `CODE_OVERLOADED` instead of double-executing.
/// `CODE_NOT_OWNER`, `CODE_OVERLOADED`, and `CODE_FS_ERR` replies are never
/// cached so clients always retry/redirect properly.
struct DedupeCache {
    map: HashMap<(FsShardId, u64), Reply>,
    order: VecDeque<(FsShardId, u64)>,
    inflight: HashSet<(FsShardId, u64)>,
    cap: usize,
}

#[inline]
fn is_transient_reply(reply: &Reply) -> bool {
    matches!(
        reply,
        Reply::Err {
            code: CODE_NOT_OWNER | CODE_OVERLOADED | CODE_FS_ERR,
            ..
        }
    )
}

impl DedupeCache {
    fn new(cap: usize) -> Self {
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
            inflight: HashSet::new(),
            cap: cap.max(1),
        }
    }

    #[inline]
    fn get(&self, shard_id: FsShardId, request_id: u64) -> Option<Reply> {
        if request_id == 0 {
            return None;
        }
        self.map.get(&(shard_id, request_id)).cloned()
    }

    #[inline]
    fn is_inflight(&self, shard_id: FsShardId, request_id: u64) -> bool {
        request_id != 0 && self.inflight.contains(&(shard_id, request_id))
    }

    #[inline]
    fn insert_inflight(&mut self, shard_id: FsShardId, request_id: u64) {
        if request_id != 0 {
            self.inflight.insert((shard_id, request_id));
        }
    }

    #[inline]
    fn remove_inflight(&mut self, shard_id: FsShardId, request_id: u64) {
        if request_id != 0 {
            self.inflight.remove(&(shard_id, request_id));
        }
    }

    fn insert(&mut self, shard_id: FsShardId, request_id: u64, reply: Reply) {
        if request_id == 0 {
            return;
        }
        let key = (shard_id, request_id);
        self.inflight.remove(&key);
        if is_transient_reply(&reply) {
            return;
        }
        if self.map.contains_key(&key) {
            return;
        }
        while self.order.len() >= self.cap {
            if let Some(oldest) = self.order.pop_front() {
                self.map.remove(&oldest);
            }
        }
        self.order.push_back(key);
        self.map.insert(key, reply);
    }
}

/// Default active WAL segment size threshold that triggers an automatic checkpoint.
pub const DEFAULT_WAL_CHECKPOINT_BYTES: u64 = 16 * 1024 * 1024;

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
    pub metrics_bind: Option<SocketAddr>,
    pub metrics_per_lane: bool,
    pub log_level: LogLevel,
    pub log_file: Option<PathBuf>,
    #[cfg(feature = "rdma")]
    pub rdma_dev: Option<String>,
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
            metrics_bind: None,
            metrics_per_lane: false,
            log_level: LogLevel::Info,
            log_file: None,
            #[cfg(feature = "rdma")]
            rdma_dev: None,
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
    joins: Vec<JoinHandle<()>>,
    ctrl_join: Option<JoinHandle<()>>,
    metrics_join: Option<JoinHandle<()>>,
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
        if let Some(metrics) = self.metrics_join.take() {
            let _ = metrics.join();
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

enum ControlCmd {
    TrackShard {
        lane_id: usize,
        shard_id: FsShardId,
        lease_epoch: u64,
    },
    UntrackShard {
        shard_id: FsShardId,
    },
    ReleaseAll(usize),
    LaneLoad {
        lane_id: usize,
        ops_total: u64,
    },
    CompactLsm {
        lane_id: usize,
        shard_id: FsShardId,
        meta_pool_id: PoolId,
        lease_epoch: u64,
    },
    Shutdown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LeaseRenewalAction {
    Keep,
    IgnoreStale,
    Reload,
}

#[inline]
fn classify_lease_renewal(current_epoch: u64, renewed_epoch: u64) -> LeaseRenewalAction {
    if renewed_epoch > current_epoch {
        LeaseRenewalAction::Reload
    } else if renewed_epoch < current_epoch {
        LeaseRenewalAction::IgnoreStale
    } else {
        LeaseRenewalAction::Keep
    }
}

/// Apply post-checkpoint LSM flush policy on a single shard.
/// Returns `(stale_lease, failed)`.
fn checkpoint_and_flush_shard(
    shard: &mut LsmShard,
    ckpt_chunk: ChunkId,
    coord: &dyn CoordClient,
    store: &dyn crate::traits::ShardStore,
    metrics: &LaneMetrics,
) -> (bool, bool) {
    match shard.engine.checkpoint_and_gc(ckpt_chunk, coord, store) {
        Ok(()) => match shard.flush_lsm_memtable_only(store, coord) {
            Ok(_) => (false, false),
            Err(FsError::StaleLease(_)) => (true, false),
            Err(_) => {
                metrics.inc_lsm_mirror_errors();
                (false, true)
            }
        },
        Err(FsError::StaleLease(_)) => (true, false),
        Err(_) => {
            metrics.inc_checkpoint_errors();
            (false, true)
        }
    }
}

/// Evict `shard` from `shards` on lease loss or post-expiry epoch advance,
/// clearing `frozen` and failing any pending mutations with `CODE_NOT_OWNER`.
fn evict_shard_for_epoch_change(
    shards: &mut BTreeMap<FsShardId, LsmShard>,
    inflight_ops: &mut HashMap<AsyncSnodeOpId, FsShardId>,
    shard_id: FsShardId,
    reason: &str,
) -> Vec<(ReplyTarget, Reply)> {
    let Some(mut shard) = shards.remove(&shard_id) else {
        return Vec::new();
    };
    shard.frozen = false;
    if let Some(op_id) = shard.in_flight_op_id() {
        inflight_ops.remove(&op_id);
    }
    shard.fail_all_pending(CODE_NOT_OWNER, reason)
}

enum ControlEvent {
    LeaseLost(FsShardId),
    LeaseRenewed {
        shard_id: FsShardId,
        lease_epoch: u64,
    },
    StandbyUpdate {
        shard_id: FsShardId,
        engine: ShardEngine,
    },
    StandbyRemove(FsShardId),
    ClusterMap(ClusterMap),
    LaneLoads(Vec<u64>),
    LsmCompacted {
        shard_id: FsShardId,
        manifest: Option<(LsmManifest, u64)>,
    },
}

enum ForwardedMsg {
    Request {
        from_lane: usize,
        req: FsRequest,
        peer_key: u64,
        request_id: u64,
    },
    Reply {
        peer_key: u64,
        request_id: u64,
        reply: Reply,
    },
}

enum IncomingReq {
    Fs {
        peer_key: u64,
        request_id: u64,
        req: FsRequest,
    },
    Status {
        peer_key: u64,
        request_id: u64,
    },
}

/// Single-threaded request queue shared between `QueueHandler`s and a lane loop.
/// Zero locks or atomics; `Session::poll` and the lane drain loop execute on the
/// exact same OS thread.
struct LocalQueue(UnsafeCell<Vec<IncomingReq>>);

// SAFETY: A lane exclusively owns both its `Session` (all `QueueHandler`s) and
// its drain loop; once spawned, both are only ever accessed from that lane thread.
unsafe impl Send for LocalQueue {}
unsafe impl Sync for LocalQueue {}

impl LocalQueue {
    fn new() -> Self {
        Self(UnsafeCell::new(Vec::new()))
    }

    #[inline]
    fn push(&self, req: IncomingReq) {
        // SAFETY: single-threaded access only.
        unsafe { (*self.0.get()).push(req) };
    }

    #[inline]
    fn swap_into(&self, dst: &mut Vec<IncomingReq>) {
        // SAFETY: single-threaded access only.
        unsafe {
            let q = &mut *self.0.get();
            if !q.is_empty() {
                std::mem::swap(q, dst);
            }
        }
    }
}

struct QueueHandler {
    op: u8,
    name: &'static str,
    queue: Arc<LocalQueue>,
}

impl RpcHandler for QueueHandler {
    fn tag(&self) -> u8 {
        self.op
    }

    fn name(&self) -> &'static str {
        self.name
    }

    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        if self.op == OP_LFS_STATUS {
            self.queue.push(IncomingReq::Status {
                peer_key: req.peer_key,
                request_id: req.request_id,
            });
            HandlerOutcome::Pending
        } else {
            match FsRequest::from_capnp(self.op, req.payload) {
                Ok(parsed) => {
                    self.queue.push(IncomingReq::Fs {
                        peer_key: req.peer_key,
                        request_id: req.request_id,
                        req: parsed,
                    });
                    HandlerOutcome::Pending
                }
                Err(e) => HandlerOutcome::Reply(Reply::err_owned(
                    CODE_FS_ERR,
                    format!("bad request proto: {e}"),
                )),
            }
        }
    }
}

struct LaneState {
    id: u64,
    lane_id: usize,
    num_lanes: usize,
    lease_ttl_ms: u64,
    use_lsm: bool,
    max_cached_inodes: Option<usize>,
    auto_split: bool,
    wal_checkpoint_bytes: u64,
    local_addr: SocketAddr,
    session: Session<BatchIoUring>,
    incoming: Arc<LocalQueue>,
    drain_buf: Vec<IncomingReq>,
    coord: CnodeCoordClient,
    store: SnodeShardStore,
    snode_async: AsyncSnodeClient,
    snode_completions: Vec<AsyncSnodeCompletion>,
    shards: BTreeMap<FsShardId, LsmShard>,
    standby_shards: BTreeMap<FsShardId, ShardEngine>,
    inflight_ops: HashMap<AsyncSnodeOpId, FsShardId>,
    dedupe: DedupeCache,
    fwd_tx: Vec<Option<Producer<ForwardedMsg>>>,
    fwd_rx: Vec<Option<Consumer<ForwardedMsg>>>,
    pending_fwd_out: Vec<VecDeque<ForwardedMsg>>,
    pending_ctrl_cmds: VecDeque<ControlCmd>,
    pending_admin: VecDeque<(FsShardId, FsRequest, ReplyTarget, u64)>,
    ctrl_tx: Producer<ControlCmd>,
    ctrl_rx: Consumer<ControlEvent>,
    lane_loads: Vec<u64>,
    metrics: Arc<LaneMetrics>,
    ops_total: u64,
    last_load_report: Instant,
    chunk_seq: u64,
    seed_ms: u64,
    events: Vec<Event>,
}

impl LaneState {
    #[inline]
    fn owner_lane(&self, shard_id: FsShardId) -> usize {
        (shard_id as usize) % self.num_lanes
    }

    fn next_chunk_id(&mut self) -> ChunkId {
        let seq = self.chunk_seq;
        self.chunk_seq = self.chunk_seq.wrapping_add(1);
        ((self.id as ChunkId) << 96)
            | ((self.lane_id as ChunkId) << 80)
            | ((self.seed_ms as ChunkId) << 32)
            | (seq as ChunkId)
    }

    fn enqueue_fwd(&mut self, dst_lane: usize, msg: ForwardedMsg) -> bool {
        if let Some(q) = self.pending_fwd_out.get_mut(dst_lane) {
            if q.is_empty() {
                if let Some(Some(tx)) = self.fwd_tx.get_mut(dst_lane) {
                    if let Err(rtrb::PushError::Full(returned)) = tx.push(msg) {
                        if q.len() >= MAX_PENDING_FWD_OUT {
                            return false;
                        }
                        q.push_back(returned);
                    }
                    return true;
                }
            } else {
                if q.len() >= MAX_PENDING_FWD_OUT {
                    return false;
                }
                q.push_back(msg);
                return true;
            }
        }
        false
    }

    fn push_ctrl_cmd(&mut self, cmd: ControlCmd, critical: bool) {
        if !critical {
            if self.pending_ctrl_cmds.is_empty() {
                if self.ctrl_tx.push(cmd).is_err() {
                    self.metrics.inc_overloaded();
                }
            }
            return;
        }
        if self.pending_ctrl_cmds.is_empty() {
            if let Err(rtrb::PushError::Full(returned)) = self.ctrl_tx.push(cmd) {
                self.metrics.inc_overloaded();
                self.pending_ctrl_cmds.push_back(returned);
            }
        } else {
            self.pending_ctrl_cmds.push_back(cmd);
        }
    }

    fn flush_ctrl_cmds(&mut self) -> bool {
        let mut pushed_any = false;
        while let Some(cmd) = self.pending_ctrl_cmds.pop_front() {
            match self.ctrl_tx.push(cmd) {
                Ok(()) => pushed_any = true,
                Err(rtrb::PushError::Full(returned)) => {
                    self.pending_ctrl_cmds.push_front(returned);
                    break;
                }
            }
        }
        pushed_any
    }

    fn push_ctrl_cmd_blocking(&mut self, mut cmd: ControlCmd) {
        self.flush_ctrl_cmds();
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            match self.ctrl_tx.push(cmd) {
                Ok(()) => return,
                Err(rtrb::PushError::Full(returned)) => {
                    cmd = returned;
                    if Instant::now() >= deadline {
                        self.metrics.inc_overloaded();
                        return;
                    }
                    thread::sleep(Duration::from_millis(1));
                }
            }
        }
    }

    fn flush_fwd_out(&mut self) -> bool {
        let mut pushed_any = false;
        for dst_lane in 0..self.fwd_tx.len() {
            let Some(tx) = self.fwd_tx[dst_lane].as_mut() else {
                continue;
            };
            let q = &mut self.pending_fwd_out[dst_lane];
            while let Some(msg) = q.pop_front() {
                match tx.push(msg) {
                    Ok(()) => pushed_any = true,
                    Err(rtrb::PushError::Full(returned)) => {
                        q.push_front(returned);
                        break;
                    }
                }
            }
        }
        pushed_any
    }

    fn send_reply(&mut self, target: ReplyTarget, reply: Reply, now: u64) {
        if target.client_req_id != 0 {
            self.dedupe
                .remove_inflight(target.shard_id, target.client_req_id);
            if !is_transient_reply(&reply) {
                self.dedupe
                    .insert(target.shard_id, target.client_req_id, reply.clone());
            }
        }
        if let Some(from_lane) = target.from_lane {
            if self.fwd_tx.get(from_lane).is_some_and(Option::is_some) {
                if self.pending_fwd_out[from_lane].len() >= MAX_PENDING_FWD_OUT {
                    self.flush_fwd_out();
                }
                if self.pending_fwd_out[from_lane].len() >= MAX_PENDING_FWD_OUT {
                    self.metrics.inc_overloaded();
                    let pushed = if let Some(Some(tx)) = self.fwd_tx.get_mut(from_lane) {
                        tx.push(ForwardedMsg::Reply {
                            peer_key: target.peer_key,
                            request_id: target.request_id,
                            reply: Reply::err(CODE_OVERLOADED, "overloaded"),
                        })
                        .is_ok()
                    } else {
                        false
                    };
                    if !pushed {
                        self.metrics.inc_fwd_reply_drops();
                    }
                    return;
                }
                if !self.enqueue_fwd(
                    from_lane,
                    ForwardedMsg::Reply {
                        peer_key: target.peer_key,
                        request_id: target.request_id,
                        reply,
                    },
                ) {
                    self.metrics.inc_overloaded();
                    self.metrics.inc_fwd_reply_drops();
                }
                return;
            }
        }
        self.events.clear();
        let _ = self.session.complete_by_key(
            target.peer_key,
            target.request_id,
            HandlerOutcome::Reply(reply),
            now,
            &mut self.events,
        );
    }

    fn run(&mut self, stop: &AtomicBool) {
        while !stop.load(Ordering::Relaxed) {
            let now = now_ms();
            let mut did_work = false;

            self.events.clear();
            let polled = self.session.poll(now);
            if !polled.is_empty() {
                did_work = true;
                self.events.extend(polled);
            }

            // Drain incoming UDP requests.
            self.incoming.swap_into(&mut self.drain_buf);
            if !self.drain_buf.is_empty() {
                did_work = true;
                let mut drained = std::mem::take(&mut self.drain_buf);
                for req in drained.drain(..) {
                    self.handle_incoming(req, now);
                }
                self.drain_buf = drained;
            }

            // Flush queued cross-lane outbound forwards before polling/draining.
            if self.flush_fwd_out() {
                did_work = true;
            }

            // Drain cross-lane SPSC forwarding mesh.
            for src_lane in 0..self.fwd_rx.len() {
                loop {
                    let msg = match self.fwd_rx[src_lane].as_mut() {
                        Some(rx) => match rx.pop() {
                            Ok(m) => m,
                            Err(_) => break,
                        },
                        None => break,
                    };
                    did_work = true;
                    match msg {
                        ForwardedMsg::Request {
                            from_lane,
                            req,
                            peer_key,
                            request_id,
                        } => {
                            let target = ReplyTarget {
                                from_lane: Some(from_lane),
                                peer_key,
                                request_id,
                                client_req_id: req.request_id(),
                                shard_id: request_shard_id(&req),
                            };
                            self.dispatch_local_fs(req, target, now);
                        }
                        ForwardedMsg::Reply {
                            peer_key,
                            request_id,
                            reply,
                        } => {
                            self.events.clear();
                            let _ = self.session.complete_by_key(
                                peer_key,
                                request_id,
                                HandlerOutcome::Reply(reply),
                                now,
                                &mut self.events,
                            );
                        }
                    }
                }
            }

            // Poll non-blocking AsyncSnodeClient completions (zero sleep).
            if self.snode_async.in_flight() > 0 {
                self.snode_completions.clear();
                self.snode_async.poll(now, &mut self.snode_completions);
                if !self.snode_completions.is_empty() {
                    did_work = true;
                    let mut completions = std::mem::take(&mut self.snode_completions);
                    for comp in completions.drain(..) {
                        self.handle_snode_completion(comp, now);
                    }
                    self.snode_completions = completions;
                }
            }

            // Drain background control-thread events.
            while let Ok(evt) = self.ctrl_rx.pop() {
                did_work = true;
                match evt {
                    ControlEvent::LeaseRenewed {
                        shard_id,
                        lease_epoch,
                    } => {
                        let action = self
                            .shards
                            .get(&shard_id)
                            .map(|s| classify_lease_renewal(s.engine.lease_epoch, lease_epoch));
                        match action {
                            Some(LeaseRenewalAction::Reload) => {
                                // Lease expired and was reacquired at a higher epoch:
                                // evict stale in-memory state + WAL/LSM handles and clear
                                // any stale `frozen` flag so the next op reloads from
                                // durable manifest + WAL (and only re-freezes if `Merging`).
                                let failed = evict_shard_for_epoch_change(
                                    &mut self.shards,
                                    &mut self.inflight_ops,
                                    shard_id,
                                    &format!(
                                        "lease renewed at higher epoch {lease_epoch} for shard {shard_id}; reloading"
                                    ),
                                );
                                for (target, reply) in failed {
                                    self.send_reply(target, reply, now);
                                }
                                self.push_ctrl_cmd(ControlCmd::UntrackShard { shard_id }, true);
                                self.drain_pending_admin(shard_id, now);
                            }
                            Some(LeaseRenewalAction::IgnoreStale) | Some(LeaseRenewalAction::Keep) | None => {}
                        }
                    }
                    ControlEvent::LeaseLost(shard_id) => {
                        let failed = evict_shard_for_epoch_change(
                            &mut self.shards,
                            &mut self.inflight_ops,
                            shard_id,
                            &format!("lease lost for shard {shard_id}"),
                        );
                        for (target, reply) in failed {
                            self.send_reply(target, reply, now);
                        }
                        self.drain_pending_admin(shard_id, now);
                    }
                    ControlEvent::ClusterMap(map) => {
                        self.snode_async.update_map(map);
                    }
                    ControlEvent::StandbyUpdate { shard_id, engine } => {
                        if !self.shards.contains_key(&shard_id) {
                            let accept = match self.standby_shards.get(&shard_id) {
                                None => true,
                                Some(cur) => {
                                    engine.lease_epoch > cur.lease_epoch
                                        || (engine.lease_epoch == cur.lease_epoch
                                            && engine.applied_lsn >= cur.applied_lsn)
                                }
                            };
                            if accept {
                                self.standby_shards.insert(shard_id, engine);
                            }
                        }
                    }
                    ControlEvent::StandbyRemove(shard_id) => {
                        self.standby_shards.remove(&shard_id);
                    }
                    ControlEvent::LaneLoads(loads) => {
                        self.lane_loads = loads;
                    }
                    ControlEvent::LsmCompacted { shard_id, manifest } => {
                        if let Some(shard) = self.shards.get_mut(&shard_id) {
                            shard.compact_inflight = false;
                            if let Some((m, v)) = manifest {
                                if let Some(lsm) = shard.lsm_mut() {
                                    lsm.apply_compacted_manifest(m, v);
                                }
                            }
                        }
                    }
                }
            }

            if self.flush_ctrl_cmds() {
                did_work = true;
            }

            if self.last_load_report.elapsed() >= LOAD_REPORT_INTERVAL {
                self.push_ctrl_cmd(
                    ControlCmd::LaneLoad {
                        lane_id: self.lane_id,
                        ops_total: self.ops_total,
                    },
                    false,
                );
                self.last_load_report = Instant::now();
            }

            // Flush any cross-lane forwards/replies generated during this tick.
            if self.flush_fwd_out() {
                did_work = true;
            }

            if !did_work {
                thread::sleep(Duration::from_micros(50));
            }
        }
        // Graceful shutdown: drain pending WAL batches, flush LSM memtables, and release all leases.
        let owned_sids: Vec<FsShardId> = self.shards.keys().copied().collect();
        for sid in owned_sids {
            self.drain_shard_wal(sid);
            if let Some(shard) = self.shards.get_mut(&sid) {
                if shard.flush_lsm_memtable_only(&self.store, &self.coord).is_err() {
                    self.metrics.inc_lsm_mirror_errors();
                }
            }
        }
        self.push_ctrl_cmd_blocking(ControlCmd::ReleaseAll(self.lane_id));
        self.push_ctrl_cmd_blocking(ControlCmd::Shutdown);
    }

    fn handle_snode_completion(&mut self, comp: AsyncSnodeCompletion, now: u64) {
        let Some(shard_id) = self.inflight_ops.remove(&comp.op_id) else {
            return;
        };
        let Some(shard) = self.shards.get_mut(&shard_id) else {
            return;
        };
        let mut outcome = match comp.outcome {
            AsyncSnodeOutcome::AppendOk { new_len, .. } => shard.complete_pending_ok(new_len),
            AsyncSnodeOutcome::Error(err) => {
                let recoverable = !matches!(
                    &err,
                    SnodeClientError::Rpc { code, .. }
                        if *code == CODE_SEALED || *code == CODE_STALE_EPOCH
                );
                if recoverable && shard.pending_can_retry() {
                    if let Ok(()) = shard.engine.seal_and_roll_wal(&self.coord, &self.store) {
                        let retry_now = now_ms();
                        if let Ok(Some(new_op_id)) =
                            shard.retry_pending_on_new_segment(&mut self.snode_async, retry_now)
                        {
                            self.metrics.inc_snode_retries();
                            self.inflight_ops.insert(new_op_id, shard_id);
                            return;
                        }
                    }
                }
                shard.complete_pending_err(&err)
            }
            other => {
                let msg = format!("unexpected async snode outcome for WAL append: {other:?}");
                shard.complete_pending_err(&SnodeClientError::Rpc {
                    code: CODE_FS_ERR,
                    message: msg,
                })
            }
        };

        for _ in 0..outcome.lsm_mirror_errors {
            self.metrics.inc_lsm_mirror_errors();
        }

        let mut replies = std::mem::take(&mut outcome.replies);
        for (target, reply) in replies.drain(..) {
            self.send_reply(target, reply, now);
        }

        if outcome.evict_shard {
            self.shards.remove(&shard_id);
            self.push_ctrl_cmd(ControlCmd::UntrackShard { shard_id }, true);
            self.drain_pending_admin(shard_id, now);
            return;
        }

        let mut compact_cmd = None;
        let mut stale_lease = false;
        if let Some(shard) = self.shards.get_mut(&shard_id) {
            shard.reclaim_replies(replies);
            if shard.lsm_should_flush() {
                match shard.flush_lsm_memtable_only(&self.store, &self.coord) {
                    Ok(_) => {}
                    Err(FsError::StaleLease(_)) => stale_lease = true,
                    Err(_) => self.metrics.inc_lsm_mirror_errors(),
                }
            }
            if !stale_lease && shard.lsm_needs_compaction() && !shard.compact_inflight {
                shard.compact_inflight = true;
                compact_cmd = Some(ControlCmd::CompactLsm {
                    lane_id: self.lane_id,
                    shard_id,
                    meta_pool_id: shard.engine.meta_pool_id,
                    lease_epoch: shard.engine.lease_epoch,
                });
            }
        }
        if stale_lease {
            self.shards.remove(&shard_id);
            self.push_ctrl_cmd(ControlCmd::UntrackShard { shard_id }, true);
            self.drain_pending_admin(shard_id, now);
            return;
        }
        if let Some(cmd) = compact_cmd {
            self.push_ctrl_cmd(cmd, true);
        }

        let need_ckpt = self.wal_checkpoint_bytes > 0
            && self
                .shards
                .get(&shard_id)
                .is_some_and(|s| s.engine.active_wal_offset() >= self.wal_checkpoint_bytes);
        if need_ckpt {
            let ckpt_chunk = self.next_chunk_id();
            let mut ckpt_compact_cmd = None;
            let mut ckpt_stale = false;
            if let Some(shard) = self.shards.get_mut(&shard_id) {
                let (stale, failed) = checkpoint_and_flush_shard(
                    shard,
                    ckpt_chunk,
                    &self.coord,
                    &self.store,
                    &self.metrics,
                );
                ckpt_stale = stale;
                if !ckpt_stale && !failed && shard.lsm_needs_compaction() && !shard.compact_inflight {
                    shard.compact_inflight = true;
                    ckpt_compact_cmd = Some(ControlCmd::CompactLsm {
                        lane_id: self.lane_id,
                        shard_id,
                        meta_pool_id: shard.engine.meta_pool_id,
                        lease_epoch: shard.engine.lease_epoch,
                    });
                }
            }
            if ckpt_stale {
                self.shards.remove(&shard_id);
                self.push_ctrl_cmd(ControlCmd::UntrackShard { shard_id }, true);
                self.drain_pending_admin(shard_id, now);
                return;
            }
            if let Some(cmd) = ckpt_compact_cmd {
                self.push_ctrl_cmd(cmd, true);
            }
        }

        self.try_flush_shard(shard_id, now);
        self.drain_pending_admin(shard_id, now);
    }

    fn try_flush_shard(&mut self, shard_id: FsShardId, mut now: u64) {
        let mut rolled = false;
        loop {
            let Some(shard) = self.shards.get_mut(&shard_id) else {
                return;
            };
            if !shard.has_pending_work() || shard.pending_batch.is_some() {
                return;
            }
            match shard.try_flush_next_batch(&mut self.snode_async, now) {
                Ok(Some(op_id)) => {
                    self.metrics.inc_group_commit_batches();
                    self.inflight_ops.insert(op_id, shard_id);
                    return;
                }
                Ok(None) => {
                    if !rolled && shard.engine.log_writer.is_some() {
                        rolled = true;
                        if shard
                            .engine
                            .seal_and_roll_wal(&self.coord, &self.store)
                            .is_ok()
                        {
                            now = now_ms();
                            continue;
                        }
                    }
                    let failed = shard.fail_all_pending(
                        CODE_FS_ERR,
                        "WAL segment full; checkpoint required before append",
                    );
                    for (target, reply) in failed {
                        self.send_reply(target, reply, now);
                    }
                    return;
                }
                Err(err) => {
                    if let Some(mut shard) = self.shards.remove(&shard_id) {
                        let failed = shard.fail_all_pending(CODE_FS_ERR, &err.to_string());
                        for (target, reply) in failed {
                            self.send_reply(target, reply, now);
                        }
                    }
                    self.push_ctrl_cmd(ControlCmd::UntrackShard { shard_id }, true);
                    self.drain_pending_admin(shard_id, now);
                    return;
                }
            }
        }
    }

    fn handle_incoming(&mut self, req: IncomingReq, now: u64) {
        match req {
            IncomingReq::Status {
                peer_key,
                request_id,
            } => {
                let status = LfsStatus {
                    node_id: self.id,
                    addr: self.local_addr.to_string(),
                    owned_shards: self.shards.keys().copied().collect(),
                    protocol_version: MORZE_PROTOCOL_VERSION,
                };
                self.send_reply(
                    ReplyTarget {
                        from_lane: None,
                        peer_key,
                        request_id,
                        client_req_id: 0,
                        shard_id: 0,
                    },
                    Reply::ok(status.to_capnp()),
                    now,
                );
            }
            IncomingReq::Fs {
                peer_key,
                request_id,
                req: parsed,
            } => {
                let shard_id = request_shard_id(&parsed);
                let target_lane = self.owner_lane(shard_id);
                if target_lane != self.lane_id {
                    if self.fwd_tx.get(target_lane).is_some_and(Option::is_some) {
                        if self.pending_fwd_out[target_lane].len() >= MAX_PENDING_FWD_OUT / 2 {
                            self.metrics.inc_overloaded();
                            self.send_reply(
                                ReplyTarget {
                                    from_lane: None,
                                    peer_key,
                                    request_id,
                                    client_req_id: 0,
                                    shard_id,
                                },
                                Reply::err(CODE_OVERLOADED, "overloaded"),
                                now,
                            );
                            return;
                        }
                        self.enqueue_fwd(
                            target_lane,
                            ForwardedMsg::Request {
                                from_lane: self.lane_id,
                                req: parsed,
                                peer_key,
                                request_id,
                            },
                        );
                        return;
                    }
                    self.send_reply(
                        ReplyTarget {
                            from_lane: None,
                            peer_key,
                            request_id,
                            client_req_id: 0,
                            shard_id,
                        },
                        Reply::err_owned(
                            CODE_FS_ERR,
                            format!("lane forwarding unavailable for lane {target_lane}"),
                        ),
                        now,
                    );
                    return;
                }
                let target = ReplyTarget {
                    from_lane: None,
                    peer_key,
                    request_id,
                    client_req_id: parsed.request_id(),
                    shard_id,
                };
                self.dispatch_local_fs(parsed, target, now);
            }
        }
    }

    fn best_effort_release_lease(&self, shard_id: FsShardId, known_epoch: Option<u64>) {
        let key = shard_table::lease_key(shard_id);
        let epoch = known_epoch.or_else(|| {
            self.coord
                .lease_get(&key)
                .ok()
                .flatten()
                .filter(|l| l.owner == Some(self.id))
                .map(|l| l.lease_epoch)
        });
        if let Some(lease_epoch) = epoch.filter(|&e| e > 0) {
            let _ = self.coord.propose(CnodeCommand::ReleaseLease {
                key,
                owner: self.id,
                lease_epoch,
            });
        }
    }

    fn ensure_shard(&mut self, shard_id: FsShardId, now: u64) -> Result<(), FsError> {
        if !self.shards.contains_key(&shard_id) {
            let map = self.coord.get_map()?;
            self.snode_async.update_map(map);
            let shards = shard_table::load_shard_table(&self.coord);
            let Some(rec) = shards.get(&shard_id) else {
                return Err(FsError::InvalidState(format!("shard {shard_id} missing")));
            };
            if rec.state == shard_table::ShardState::Dissolved {
                return Err(FsError::InvalidState(format!(
                    "shard {shard_id} is dissolved"
                )));
            }
            let lease_until = now.saturating_add(self.lease_ttl_ms);
            let engine = if let Some(standby) = self.standby_shards.remove(&shard_id) {
                match ShardEngine::promote_standby(
                    standby,
                    self.id,
                    lease_until,
                    now,
                    &self.coord,
                    &self.store,
                ) {
                    Ok(promoted) => promoted,
                    Err(e) => {
                        self.best_effort_release_lease(shard_id, None);
                        if let Ok(refreshed) =
                            ShardEngine::open_standby_readonly(shard_id, &self.coord, &self.store)
                        {
                            self.standby_shards.insert(shard_id, refreshed);
                        }
                        return Err(e);
                    }
                }
            } else {
                match ShardEngine::open_from_store(
                    shard_id,
                    self.id,
                    lease_until,
                    now,
                    &self.coord,
                    &self.store,
                ) {
                    Ok(eng) => eng,
                    Err(e) => {
                        self.best_effort_release_lease(shard_id, None);
                        return Err(e);
                    }
                }
            };
            let lease_epoch = engine.lease_epoch;
            let meta_pool_id = engine.meta_pool_id;
            let mut lsm_shard = LsmShard::new(engine);
            if rec.state == shard_table::ShardState::Merging {
                lsm_shard.frozen = true;
            }
            if self.use_lsm {
                let lsm_cfg = LsmStoreConfig::new(shard_id, meta_pool_id);
                let lsm = match LsmMetadataStore::open_with_wal(lsm_cfg, &self.coord, &self.store) {
                    Ok(lsm) => lsm,
                    Err(e) => {
                        self.best_effort_release_lease(shard_id, Some(lease_epoch));
                        return Err(e);
                    }
                };
                lsm_shard = lsm_shard.with_lsm(lsm);
                if let Some(cap) = self.max_cached_inodes {
                    lsm_shard = lsm_shard.with_max_cached_inodes(Some(cap));
                }
            }
            self.shards.insert(shard_id, lsm_shard);
            self.push_ctrl_cmd(
                ControlCmd::TrackShard {
                    lane_id: self.lane_id,
                    shard_id,
                    lease_epoch,
                },
                true,
            );
        }
        Ok(())
    }

    fn maybe_auto_split(&mut self, shard_id: FsShardId, dir_inode: InodeId, now: u64) {
        if !self.auto_split {
            return;
        }
        let candidate = {
            let Some(shard) = self.shards.get_mut(&shard_id) else {
                return;
            };
            if dir_inode == shard.engine.root_inode {
                return;
            }
            let Some(dir_node) = shard.engine.inodes.get(&dir_inode) else {
                return;
            };
            if dir_node.kind != crate::model::InodeKind::Dir {
                return;
            }
            let Some(parent_id) = dir_node.parent else {
                return;
            };
            let threshold = dir_node.settings.as_ref().and_then(|s| s.split_threshold);
            if shard.heat.should_split(dir_inode, threshold, now).is_none() {
                return;
            }
            let Some(dir_name) = shard
                .engine
                .dir_entries
                .range((parent_id, String::new())..)
                .take_while(|((p, _), _)| *p == parent_id)
                .find_map(|((_, name), entry)| match entry {
                    crate::model::DirEntry::Inode(id) if *id == dir_inode => Some(name.clone()),
                    _ => None,
                })
            else {
                return;
            };
            shard.heat.mark_split_started(now);
            (parent_id, dir_name)
        };

        let (parent_id, dir_name) = candidate;
        self.drain_shard_wal(shard_id);
        let table = shard_table::load_shard_table(&self.coord);
        let min_child_id = table.keys().copied().max().map(|m| m + 1).unwrap_or(1);
        let (_target_lane, child_shard_id) =
            select_child_shard_for_least_loaded_lane(min_child_id, self.num_lanes, &self.lane_loads);
        let child_ckpt = self.next_chunk_id();

        if let Some(shard) = self.shards.get_mut(&shard_id) {
            match shard.engine.split_subtree(
                parent_id,
                &dir_name,
                child_shard_id,
                child_ckpt,
                &self.coord,
                &self.store,
            ) {
                Ok(_) => {
                    shard.invalidate_lsm();
                    self.metrics.inc_splits_completed();
                }
                Err(_) => {}
            }
            shard.heat.mark_split_finished();
        }
    }

    fn err_to_reply(err: FsError) -> Reply {
        let code = err.wire_code();
        let msg = err.to_string();
        if code == CODE_FS_ERR && msg.contains("held by node") {
            Reply::err_owned(CODE_NOT_OWNER, msg)
        } else {
            Reply::err_owned(code, msg)
        }
    }

    fn dispatch_local_fs(&mut self, req: FsRequest, target: ReplyTarget, now: u64) {
        self.ops_total = self.ops_total.wrapping_add(1);
        self.metrics.inc_ops();
        let shard_id = request_shard_id(&req);
        if let Err(err) = self.ensure_shard(shard_id, now) {
            self.send_reply(target, Self::err_to_reply(err), now);
            return;
        }
        let client_req_id = req.request_id();
        if client_req_id != 0 {
            if let Some(cached) = self.dedupe.get(shard_id, client_req_id) {
                let hit_target = ReplyTarget {
                    client_req_id: 0,
                    ..target
                };
                self.send_reply(hit_target, cached, now);
                return;
            }
            if self.dedupe.is_inflight(shard_id, client_req_id) {
                self.metrics.inc_overloaded();
                let busy_target = ReplyTarget {
                    client_req_id: 0,
                    ..target
                };
                self.send_reply(
                    busy_target,
                    Reply::err(CODE_OVERLOADED, "request already in flight"),
                    now,
                );
                return;
            }
        }
        let heat_dir = if self.auto_split {
            match &req {
                FsRequest::Lookup { parent, .. }
                | FsRequest::Mkdir { parent, .. }
                | FsRequest::Create { parent, .. }
                | FsRequest::Unlink { parent, .. }
                | FsRequest::Rmdir { parent, .. } => Some(*parent),
                FsRequest::Readdir { dir, .. }
                | FsRequest::GetDirSettings { dir, .. }
                | FsRequest::SetDirSettings { dir, .. } => Some(*dir),
                FsRequest::Rename { new_parent, .. } => Some(*new_parent),
                _ => None,
            }
        } else {
            None
        };

        match req {
            // Lock-free, zero-I/O hot-cache reads (faulting from LSM SSTs only on cold miss).
            FsRequest::Lookup { parent, name, .. } => {
                self.metrics.inc_reads();
                let shard = self.shards.get_mut(&shard_id).expect("shard present");
                let reply = if self.use_lsm {
                    match shard.lookup_with_store(parent, &name, &self.store, now) {
                        Ok((entry, hit)) => {
                            if hit {
                                self.metrics.inc_hot_cache_hits();
                            } else {
                                self.metrics.inc_hot_cache_misses();
                            }
                            Reply::ok(FsResponse::Lookup(entry).to_capnp())
                        }
                        Err(e) => {
                            self.metrics.inc_hot_cache_misses();
                            Self::err_to_reply(e)
                        }
                    }
                } else {
                    let (entry, hit) = shard.lookup_cached_hit(parent, &name, now);
                    if hit {
                        self.metrics.inc_hot_cache_hits();
                    } else {
                        self.metrics.inc_hot_cache_misses();
                    }
                    Reply::ok(FsResponse::Lookup(entry).to_capnp())
                };
                self.send_reply(target, reply, now);
            }
            FsRequest::Stat { inode, .. } => {
                self.metrics.inc_reads();
                let shard = self.shards.get_mut(&shard_id).expect("shard present");
                let reply = if self.use_lsm {
                    match shard.stat_with_store(inode, &self.store, now) {
                        Ok((ino, hit)) => {
                            if hit {
                                self.metrics.inc_hot_cache_hits();
                            } else {
                                self.metrics.inc_hot_cache_misses();
                            }
                            Reply::ok(FsResponse::Stat(ino).to_capnp())
                        }
                        Err(e) => {
                            self.metrics.inc_hot_cache_misses();
                            Self::err_to_reply(e)
                        }
                    }
                } else {
                    let (res, hit) = shard.stat_cached_hit(inode, now);
                    if hit {
                        self.metrics.inc_hot_cache_hits();
                    } else {
                        self.metrics.inc_hot_cache_misses();
                    }
                    match res {
                        Ok(ino) => Reply::ok(FsResponse::Stat(ino).to_capnp()),
                        Err(e) => Self::err_to_reply(e),
                    }
                };
                self.send_reply(target, reply, now);
            }
            FsRequest::Readdir {
                dir,
                cursor,
                limit,
                ..
            } => {
                self.metrics.inc_reads();
                let shard = self.shards.get_mut(&shard_id).expect("shard present");
                let res = if self.use_lsm {
                    shard.readdir_page_with_store(dir, &cursor, limit, &self.store, now)
                } else {
                    shard.readdir_page_cached(dir, &cursor, limit, now)
                };
                let reply = match res {
                    Ok((entries, has_more, next_cursor)) => Reply::ok(
                        FsResponse::Readdir {
                            entries,
                            has_more,
                            next_cursor,
                        }
                        .to_capnp(),
                    ),
                    Err(e) => Self::err_to_reply(e),
                };
                self.send_reply(target, reply, now);
            }
            FsRequest::GetDirSettings { dir, .. } => {
                self.metrics.inc_reads();
                let shard = self.shards.get_mut(&shard_id).expect("shard present");
                let reply = match shard.get_dir_settings_cached(dir, now) {
                    Ok(s) => Reply::ok(FsResponse::GetDirSettings(s).to_capnp()),
                    Err(e) => Self::err_to_reply(e),
                };
                self.send_reply(target, reply, now);
            }
            // Hot-path WAL mutations: validate, enqueue into next_batch, double-buffered flush.
            FsRequest::Mkdir { .. }
            | FsRequest::Create { .. }
            | FsRequest::Unlink { .. }
            | FsRequest::Rmdir { .. }
            | FsRequest::Rename { .. }
            | FsRequest::SetPerms { .. }
            | FsRequest::SetDirSettings { .. }
            | FsRequest::CommitRollingAppend { .. }
            | FsRequest::CommitTailAppend { .. }
            | FsRequest::SealFile { .. }
            | FsRequest::ReplaceExtents { .. } => {
                let overloaded = self
                    .shards
                    .get(&shard_id)
                    .is_some_and(|s| s.next_batch.len() >= MAX_NEXT_BATCH)
                    || self.snode_async.in_flight() >= MAX_SNODE_INFLIGHT;
                if overloaded {
                    self.metrics.inc_overloaded();
                    let overloaded_target = ReplyTarget {
                        client_req_id: 0,
                        ..target
                    };
                    self.send_reply(
                        overloaded_target,
                        Reply::err(CODE_OVERLOADED, "overloaded"),
                        now,
                    );
                    return;
                }
                self.dedupe.insert_inflight(shard_id, client_req_id);
                let enqueue_res = {
                    let shard = self.shards.get_mut(&shard_id).expect("shard present");
                    shard.enqueue_mutation(req, target, now)
                };
                if let Err(err) = enqueue_res {
                    self.send_reply(target, Self::err_to_reply(err), now);
                    return;
                }
                self.metrics.inc_writes();
                self.try_flush_shard(shard_id, now);
            }
            // Rare admin/lifecycle ops: wait asynchronously if a WAL batch is in flight.
            FsRequest::Checkpoint { .. }
            | FsRequest::SplitSubtree { .. }
            | FsRequest::PrepareMerge { .. }
            | FsRequest::CompleteMerge { .. } => {
                self.dedupe.insert_inflight(shard_id, client_req_id);
                let has_pending = self
                    .shards
                    .get(&shard_id)
                    .is_some_and(|s| s.has_pending_work());
                if has_pending {
                    self.pending_admin.push_back((shard_id, req, target, now));
                    return;
                }
                self.execute_admin_op(shard_id, req, target, now);
            }
        }
        if let Some(dir) = heat_dir {
            self.maybe_auto_split(shard_id, dir, now);
        }
    }

    fn drain_pending_admin(&mut self, shard_id: FsShardId, now: u64) {
        let has_pending = self
            .shards
            .get(&shard_id)
            .is_some_and(|s| s.has_pending_work());
        if has_pending {
            return;
        }
        let mut ready = Vec::new();
        let mut i = 0;
        while i < self.pending_admin.len() {
            if self.pending_admin[i].0 == shard_id {
                ready.push(self.pending_admin.remove(i).expect("index valid"));
            } else {
                i += 1;
            }
        }
        for (sid, req, target, _) in ready {
            self.execute_admin_op(sid, req, target, now);
        }
    }

    fn execute_admin_op(
        &mut self,
        shard_id: FsShardId,
        req: FsRequest,
        target: ReplyTarget,
        now: u64,
    ) {
        match req {
            FsRequest::Checkpoint { .. } => {
                let ckpt_chunk = self.next_chunk_id();
                let reply = match self.shards.get_mut(&shard_id) {
                    Some(shard) => match shard
                        .engine
                        .checkpoint_and_gc(ckpt_chunk, &self.coord, &self.store)
                    {
                        Ok(()) => Reply::ok(FsResponse::Checkpoint(ckpt_chunk).to_capnp()),
                        Err(e) => {
                            if !matches!(e, FsError::StaleLease(_)) {
                                self.metrics.inc_checkpoint_errors();
                            }
                            Self::err_to_reply(e)
                        }
                    },
                    None => Reply::err_owned(CODE_NOT_OWNER, format!("shard {shard_id} evicted")),
                };
                self.send_reply(target, reply, now);
            }
            FsRequest::SplitSubtree {
                parent,
                name,
                child_shard_id,
                ..
            } => {
                let child_ckpt = self.next_chunk_id();
                let reply = match self.shards.get_mut(&shard_id) {
                    Some(shard) => {
                        match shard.engine.split_subtree(
                            parent,
                            &name,
                            child_shard_id,
                            child_ckpt,
                            &self.coord,
                            &self.store,
                        ) {
                            Ok(_) => {
                                shard.invalidate_lsm();
                                self.metrics.inc_splits_completed();
                                Reply::ok(FsResponse::SplitSubtree.to_capnp())
                            }
                            Err(e) => Self::err_to_reply(e),
                        }
                    }
                    None => Reply::err_owned(CODE_NOT_OWNER, format!("shard {shard_id} evicted")),
                };
                self.send_reply(target, reply, now);
            }
            FsRequest::PrepareMerge {
                parent_shard_id, ..
            } => {
                let reply = match self.shards.get_mut(&shard_id) {
                    Some(shard) => match shard.engine.prepare_merge(parent_shard_id, &self.coord) {
                        Ok(snap) => {
                            shard.frozen = true;
                            Reply::ok(FsResponse::PrepareMerge(snap.into()).to_capnp())
                        }
                        Err(e) => Self::err_to_reply(e),
                    },
                    None => Reply::err_owned(CODE_NOT_OWNER, format!("shard {shard_id} evicted")),
                };
                self.send_reply(target, reply, now);
            }
            FsRequest::CompleteMerge {
                parent,
                name,
                snapshot,
                ..
            } => {
                let reply = match self.shards.get_mut(&shard_id) {
                    Some(shard) => {
                        match shard.engine.complete_merge(
                            parent,
                            &name,
                            snapshot.into(),
                            &self.coord,
                            &self.store,
                        ) {
                            Ok(()) => {
                                shard.invalidate_lsm();
                                Reply::ok(FsResponse::CompleteMerge.to_capnp())
                            }
                            Err(e) => Self::err_to_reply(e),
                        }
                    }
                    None => Reply::err_owned(CODE_NOT_OWNER, format!("shard {shard_id} evicted")),
                };
                self.send_reply(target, reply, now);
            }
            _ => unreachable!("non-admin request passed to execute_admin_op"),
        }
    }

    fn drain_shard_wal(&mut self, shard_id: FsShardId) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            let pending = self
                .shards
                .get(&shard_id)
                .map(|s| s.has_pending_work())
                .unwrap_or(false);
            if !pending {
                break;
            }
            let now = now_ms();
            self.try_flush_shard(shard_id, now);
            if self.snode_async.in_flight() > 0 {
                self.snode_completions.clear();
                self.snode_async.poll(now, &mut self.snode_completions);
                if !self.snode_completions.is_empty() {
                    let mut completions = std::mem::take(&mut self.snode_completions);
                    for comp in completions.drain(..) {
                        self.handle_snode_completion(comp, now);
                    }
                    self.snode_completions = completions;
                    continue;
                }
            }
            thread::sleep(Duration::from_micros(50));
        }
    }
}

/// Multi-lane `lfsnode` metadata server builder/runner.
pub struct LfsServer {
    config: LfsConfig,
}

impl LfsServer {
    /// Construct a single-lane [`LfsServer`] handle descriptor (call [`LfsServer::spawn`]
    /// to launch all lane threads and the background control thread).
    pub fn new(config: LfsConfig) -> io::Result<Self> {
        Ok(Self { config })
    }

    fn try_register(coord: &CnodeCoordClient, id: u64, lane_addrs: &[SocketAddr]) -> bool {
        let addrs: Vec<String> = lane_addrs.iter().map(|a| a.to_string()).collect();
        let info = LfsNodeInfo {
            node_id: id,
            addr: addrs[0].clone(),
            lane_addrs: addrs,
        };
        let Ok(value) = morze_lfs_proto::disk_codec::encode_node_info_packed(&info) else {
            return false;
        };
        coord
            .propose(CnodeCommand::KvTxn {
                compares: Vec::new(),
                ops: vec![KvOp::Put {
                    key: shard_table::node_key(id),
                    value,
                    lease_key: None,
                }],
            })
            .is_ok()
    }

    /// Spawn `config.lanes` lane threads (`lfsnode-lane-{0..N-1}`), an `N x N`
    /// lock-free `rtrb` SPSC forwarding mesh, and one background control thread
    /// (`lfsnode-{id}-ctrl`).
    pub fn spawn(config: LfsConfig) -> io::Result<LfsHandle> {
        let num_lanes = config.lanes.max(1);
        let mut sessions = Vec::with_capacity(num_lanes);
        let mut queues = Vec::with_capacity(num_lanes);
        let mut lane_addrs = Vec::with_capacity(num_lanes);

        for lane_id in 0..num_lanes {
            let bind_addr = if lane_id == 0 {
                config.bind
            } else {
                SocketAddr::new(config.bind.ip(), 0)
            };
            let bearer = BatchIoUring::bind(bind_addr, SERVER_FRAME_SIZE)?;
            let local_addr = bearer.local_addr();
            lane_addrs.push(local_addr);

            let incoming = Arc::new(LocalQueue::new());
            let mut session =
                Session::server(bearer, Budget::new(DEFAULT_MAX_INFLIGHT, DEFAULT_MTU));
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
            sessions.push(session);
            queues.push(incoming);
        }

        // Build N x N lock-free rtrb SPSC forwarding mesh.
        let mut all_fwd_tx: Vec<Vec<Option<Producer<ForwardedMsg>>>> = (0..num_lanes)
            .map(|_| (0..num_lanes).map(|_| None).collect())
            .collect();
        let mut all_fwd_rx: Vec<Vec<Option<Consumer<ForwardedMsg>>>> = (0..num_lanes)
            .map(|_| (0..num_lanes).map(|_| None).collect())
            .collect();
        for src in 0..num_lanes {
            for dst in 0..num_lanes {
                if src != dst {
                    let (tx, rx) = RingBuffer::<ForwardedMsg>::new(FWD_RING_CAP);
                    all_fwd_tx[src][dst] = Some(tx);
                    all_fwd_rx[dst][src] = Some(rx);
                }
            }
        }

        // Per-lane SPSC rings to the single background control thread.
        let mut ctrl_cmd_txs = Vec::with_capacity(num_lanes);
        let mut ctrl_cmd_rxs = Vec::with_capacity(num_lanes);
        let mut ctrl_evt_txs = Vec::with_capacity(num_lanes);
        let mut ctrl_evt_rxs = Vec::with_capacity(num_lanes);
        for _ in 0..num_lanes {
            let (cmd_tx, cmd_rx) = RingBuffer::<ControlCmd>::new(CTRL_RING_CAP);
            let (evt_tx, evt_rx) = RingBuffer::<ControlEvent>::new(CTRL_RING_CAP);
            ctrl_cmd_txs.push(cmd_tx);
            ctrl_cmd_rxs.push(cmd_rx);
            ctrl_evt_txs.push(evt_tx);
            ctrl_evt_rxs.push(evt_rx);
        }

        let ctrl_coord = CnodeCoordClient::from_anchor(&config.anchor)
            .map_err(|e| io::Error::other(e.to_string()))?;
        let registered = Self::try_register(&ctrl_coord, config.id, &lane_addrs);
        let initial_map = ctrl_coord.get_map().ok();
        let last_epoch_init = initial_map.as_ref().map(|m| m.map_epoch).unwrap_or(0);

        let node_id = config.id;
        let lease_ttl_ms = config.lease_ttl_ms;
        let lease_renew_interval =
            Duration::from_millis(lease_renew_interval_ms(lease_ttl_ms, node_id));
        let follow_shards = config.follow_shards;
        let ctrl_store = if follow_shards || config.use_lsm {
            Some(
                SnodeShardStore::from_anchor(&config.anchor)
                    .map_err(|e| io::Error::other(e.to_string()))?,
            )
        } else {
            None
        };
        let ctrl_lane_addrs = lane_addrs.clone();
        let ctrl_join = thread::Builder::new()
            .name(format!("lfsnode-{node_id}-ctrl"))
            .spawn(move || {
                let mut registered = registered;
                let mut last_reg = Instant::now();
                let mut last_renew = Instant::now();
                let mut last_follow = Instant::now();
                let mut last_epoch = last_epoch_init;
                let mut tracked: Vec<(usize, FsShardId, u64)> = Vec::new();
                #[allow(clippy::type_complexity)]
                let mut last_standby_ver: HashMap<
                    FsShardId,
                    (Option<ChunkId>, u64, u64, Option<(u64, Option<u64>, u64, bool)>),
                > = HashMap::new();
                let mut lane_loads = vec![0u64; num_lanes];
                let mut shutdown_count = 0usize;
                let mut pending_evts: Vec<VecDeque<ControlEvent>> =
                    (0..num_lanes).map(|_| VecDeque::new()).collect();

                loop {
                    for (lane_idx, tx) in ctrl_evt_txs.iter_mut().enumerate() {
                        let q = &mut pending_evts[lane_idx];
                        while let Some(evt) = q.pop_front() {
                            match tx.push(evt) {
                                Ok(()) => {}
                                Err(rtrb::PushError::Full(returned)) => {
                                    q.push_front(returned);
                                    break;
                                }
                            }
                        }
                    }

                    let mut loads_changed = false;
                    for rx in &mut ctrl_cmd_rxs {
                        while let Ok(cmd) = rx.pop() {
                            match cmd {
                                ControlCmd::TrackShard {
                                    lane_id,
                                    shard_id,
                                    lease_epoch,
                                } => {
                                    if let Some(entry) =
                                        tracked.iter_mut().find(|(_, sid, _)| *sid == shard_id)
                                    {
                                        entry.0 = lane_id;
                                        entry.2 = lease_epoch;
                                    } else {
                                        tracked.push((lane_id, shard_id, lease_epoch));
                                    }
                                }
                                ControlCmd::UntrackShard { shard_id } => {
                                    tracked.retain(|&(_, sid, _)| sid != shard_id);
                                }
                                ControlCmd::ReleaseAll(lane_id) => {
                                    let mut i = 0;
                                    while i < tracked.len() {
                                        if tracked[i].0 != lane_id {
                                            i += 1;
                                            continue;
                                        }
                                        let (_, sid, mut epoch) = tracked.swap_remove(i);
                                        let key = shard_table::lease_key(sid);
                                        if epoch == 0 {
                                            if let Ok(Some(lease)) = ctrl_coord.lease_get(&key) {
                                                epoch = lease.lease_epoch;
                                            }
                                        }
                                        if epoch > 0 {
                                            let _ = ctrl_coord.propose(CnodeCommand::ReleaseLease {
                                                key,
                                                owner: node_id,
                                                lease_epoch: epoch,
                                            });
                                        }
                                    }
                                }
                                ControlCmd::LaneLoad { lane_id, ops_total } => {
                                    if lane_id < lane_loads.len()
                                        && lane_loads[lane_id] != ops_total
                                    {
                                        lane_loads[lane_id] = ops_total;
                                        loads_changed = true;
                                    }
                                }
                                ControlCmd::CompactLsm {
                                    lane_id,
                                    shard_id,
                                    meta_pool_id,
                                    lease_epoch,
                                } => {
                                    let manifest = if let Some(ref store) = ctrl_store {
                                        let cfg = LsmStoreConfig::new(shard_id, meta_pool_id);
                                        match LsmMetadataStore::open_from_coord(cfg, &ctrl_coord) {
                                            Ok(mut lsm) => {
                                                match lsm.compact_all(
                                                    store,
                                                    &ctrl_coord,
                                                    lease_epoch,
                                                ) {
                                                    Ok(outcomes) if !outcomes.is_empty() => Some((
                                                        lsm.manifest().clone(),
                                                        lsm.manifest_version(),
                                                    )),
                                                    Ok(_) => None,
                                                    Err(err) => {
                                                        eprintln!(
                                                            "lfsnode-{node_id}-ctrl: background LSM compaction failed for shard {shard_id}: {err}"
                                                        );
                                                        None
                                                    }
                                                }
                                            }
                                            Err(err) => {
                                                eprintln!(
                                                    "lfsnode-{node_id}-ctrl: open_from_coord failed for shard {shard_id} compaction: {err}"
                                                );
                                                None
                                            }
                                        }
                                    } else {
                                        None
                                    };
                                    let evt = ControlEvent::LsmCompacted { shard_id, manifest };
                                    if let Some(tx) = ctrl_evt_txs.get_mut(lane_id) {
                                        if pending_evts[lane_id].is_empty() {
                                            if let Err(rtrb::PushError::Full(returned)) =
                                                tx.push(evt)
                                            {
                                                pending_evts[lane_id].push_back(returned);
                                            }
                                        } else {
                                            pending_evts[lane_id].push_back(evt);
                                        }
                                    }
                                }
                                ControlCmd::Shutdown => {
                                    shutdown_count += 1;
                                }
                            }
                        }
                    }
                    if shutdown_count >= num_lanes {
                        return;
                    }
                    if loads_changed {
                        for (lane_idx, tx) in ctrl_evt_txs.iter_mut().enumerate() {
                            if tx
                                .push(ControlEvent::LaneLoads(lane_loads.clone()))
                                .is_err()
                            {
                                eprintln!(
                                    "lfsnode-{node_id}-ctrl: lane {lane_idx} evt ring full; skipping LaneLoads"
                                );
                            }
                        }
                    }
                    if !registered && last_reg.elapsed() >= Duration::from_millis(250) {
                        registered = Self::try_register(&ctrl_coord, node_id, &ctrl_lane_addrs);
                        last_reg = Instant::now();
                    }
                    if follow_shards && last_follow.elapsed() >= FOLLOW_INTERVAL {
                        if let Some(ref store) = ctrl_store {
                            let table = shard_table::load_shard_table(&ctrl_coord);
                            // Prune dissolved shards or shards removed from the table.
                            let stale_sids: Vec<FsShardId> = last_standby_ver
                                .keys()
                                .copied()
                                .filter(|sid| {
                                    table
                                        .get(sid)
                                        .is_none_or(|r| r.state == shard_table::ShardState::Dissolved)
                                })
                                .collect();
                            for sid in stale_sids {
                                last_standby_ver.remove(&sid);
                                let owner_lane = (sid as usize) % num_lanes;
                                if let Some(tx) = ctrl_evt_txs.get_mut(owner_lane) {
                                    let evt = ControlEvent::StandbyRemove(sid);
                                    if pending_evts[owner_lane].is_empty() {
                                        if let Err(rtrb::PushError::Full(returned)) = tx.push(evt) {
                                            pending_evts[owner_lane].push_back(returned);
                                        }
                                    } else {
                                        pending_evts[owner_lane].push_back(evt);
                                    }
                                }
                            }
                            for (&sid, rec) in &table {
                                if rec.state == shard_table::ShardState::Dissolved {
                                    continue;
                                }
                                if tracked.iter().any(|&(_, owned, _)| owned == sid) {
                                    last_standby_ver.remove(&sid);
                                    continue;
                                }
                                let manifest =
                                    crate::log_bridge::load_manifest_from_coord(&ctrl_coord, sid)
                                        .ok()
                                        .flatten();
                                let manifest_epoch = manifest.as_ref().map(|m| m.epoch).unwrap_or(0);
                                let tail_seg = manifest.as_ref().and_then(|m| {
                                    m.segments
                                        .last()
                                        .map(|s| (s.seg_id, s.end_lsn, s.byte_len, s.sealed))
                                });
                                let ver = (
                                    rec.checkpoint_chunk,
                                    rec.applied_lsn,
                                    manifest_epoch,
                                    tail_seg,
                                );
                                if last_standby_ver.get(&sid) == Some(&ver) {
                                    continue;
                                }
                                if let Ok(engine) =
                                    ShardEngine::open_standby_readonly(sid, &ctrl_coord, store)
                                {
                                    let owner_lane = (sid as usize) % num_lanes;
                                    if let Some(tx) = ctrl_evt_txs.get_mut(owner_lane) {
                                        if tx
                                            .push(ControlEvent::StandbyUpdate {
                                                shard_id: sid,
                                                engine,
                                            })
                                            .is_err()
                                        {
                                            eprintln!(
                                                "lfsnode-{node_id}-ctrl: lane {owner_lane} evt ring full; skipping StandbyUpdate for shard {sid}"
                                            );
                                        } else {
                                            last_standby_ver.insert(sid, ver);
                                        }
                                    }
                                }
                            }
                        }
                        last_follow = Instant::now();
                    }
                    if last_renew.elapsed() >= lease_renew_interval {
                        if let Ok(map) = ctrl_coord.get_map() {
                            if map.map_epoch != last_epoch {
                                last_epoch = map.map_epoch;
                                for (lane_idx, tx) in ctrl_evt_txs.iter_mut().enumerate() {
                                    let evt = ControlEvent::ClusterMap(map.clone());
                                    if pending_evts[lane_idx].is_empty() {
                                        if let Err(rtrb::PushError::Full(returned)) = tx.push(evt) {
                                            eprintln!(
                                                "lfsnode-{node_id}-ctrl: lane {lane_idx} evt ring full; buffering ClusterMap"
                                            );
                                            pending_evts[lane_idx].push_back(returned);
                                        }
                                    } else {
                                        pending_evts[lane_idx].push_back(evt);
                                    }
                                }
                            }
                        }
                        let now = now_ms();
                        let lease_until = now.saturating_add(lease_ttl_ms);
                        let mut i = 0;
                        while i < tracked.len() {
                            let (lane_id, sid, _) = tracked[i];
                            match shard_table::acquire_shard_lease(
                                &ctrl_coord,
                                sid,
                                node_id,
                                lease_until,
                                now,
                            ) {
                                Ok(rec) => {
                                    tracked[i].2 = rec.lease_epoch;
                                    if let Some(tx) = ctrl_evt_txs.get_mut(lane_id) {
                                        let evt = ControlEvent::LeaseRenewed {
                                            shard_id: sid,
                                            lease_epoch: rec.lease_epoch,
                                        };
                                        if pending_evts[lane_id].is_empty() {
                                            if let Err(rtrb::PushError::Full(returned)) =
                                                tx.push(evt)
                                            {
                                                eprintln!(
                                                    "lfsnode-{node_id}-ctrl: lane {lane_id} evt ring full; buffering LeaseRenewed for shard {sid}"
                                                );
                                                pending_evts[lane_id].push_back(returned);
                                            }
                                        } else {
                                            pending_evts[lane_id].push_back(evt);
                                        }
                                    }
                                    i += 1;
                                }
                                Err(_) => {
                                    let evt = ControlEvent::LeaseLost(sid);
                                    if let Some(tx) = ctrl_evt_txs.get_mut(lane_id) {
                                        if pending_evts[lane_id].is_empty() {
                                            if let Err(rtrb::PushError::Full(returned)) =
                                                tx.push(evt)
                                            {
                                                eprintln!(
                                                    "lfsnode-{node_id}-ctrl: lane {lane_id} evt ring full; buffering LeaseLost for shard {sid}"
                                                );
                                                pending_evts[lane_id].push_back(returned);
                                            }
                                        } else {
                                            pending_evts[lane_id].push_back(evt);
                                        }
                                    }
                                    tracked.swap_remove(i);
                                }
                            }
                        }
                        last_renew = Instant::now();
                    }
                    thread::sleep(Duration::from_millis(10));
                }
            })?;

        let stop = Arc::new(AtomicBool::new(false));
        let log_output = match config.log_file.clone() {
            Some(path) => LogOutput::File(path),
            None => LogOutput::Stderr,
        };
        let (logger_sys, mut lane_loggers) = LoggerSystem::start(LoggerConfig {
            num_lanes: 1,
            level: config.log_level,
            output: log_output,
            ..LoggerConfig::default()
        })?;
        let logger = Arc::new(logger_sys);
        let mut lifecycle_log = lane_loggers.pop().expect("lifecycle logger present");

        let metrics = Arc::new(MetricsRegistry::new(num_lanes));
        let (metrics_addr, metrics_join) = if let Some(bind) = config.metrics_bind {
            let log_control = Some(logger.control());
            let log_for_dump = Arc::clone(&logger);
            let debug_logs_fn = Arc::new(move |limit: usize, format: LogFormat| {
                log_for_dump.dump_flight_recorder(limit, format)
            });
            let (addr, jh) = spawn_metrics_http_with_options(
                bind,
                Arc::clone(&metrics),
                Arc::clone(&stop),
                config.metrics_per_lane,
                log_control,
                Some(debug_logs_fn),
            )?;
            (Some(addr), Some(jh))
        } else {
            (None, None)
        };
        let mut joins = Vec::with_capacity(num_lanes);
        let seed_ms = now_ms();

        // Drain vectors in reverse order so indices stay aligned without cloning.
        let mut fwd_tx_iter = all_fwd_tx.into_iter();
        let mut fwd_rx_iter = all_fwd_rx.into_iter();
        let mut cmd_tx_iter = ctrl_cmd_txs.into_iter();
        let mut evt_rx_iter = ctrl_evt_rxs.into_iter();
        let mut sess_iter = sessions.into_iter();
        let mut queue_iter = queues.into_iter();

        for lane_id in 0..num_lanes {
            let local_addr = lane_addrs[lane_id];
            let session = sess_iter.next().expect("session present");
            let incoming = queue_iter.next().expect("queue present");
            let fwd_tx = fwd_tx_iter.next().expect("fwd_tx present");
            let fwd_rx = fwd_rx_iter.next().expect("fwd_rx present");
            let ctrl_tx = cmd_tx_iter.next().expect("ctrl_tx present");
            let ctrl_rx = evt_rx_iter.next().expect("ctrl_rx present");

            let coord = CnodeCoordClient::from_anchor(&config.anchor)
                .map_err(|e| io::Error::other(e.to_string()))?;
            let store = SnodeShardStore::from_anchor(&config.anchor)
                .map_err(|e| io::Error::other(e.to_string()))?;
            #[cfg(feature = "rdma")]
            if let Some(ref dev) = config.rdma_dev {
                store.enable_rdma(morze_snode_client::RdmaClientConfig::new(dev.clone()));
            }
            let snode_async = match initial_map.clone() {
                Some(m) => AsyncSnodeClient::from_map(m),
                None => AsyncSnodeClient::from_anchor(&config.anchor)
                    .map_err(|e| io::Error::other(e.to_string()))?,
            }
            .with_timeout_ms(1_500);

            let stop_clone = Arc::clone(&stop);
            let mut lane = LaneState {
                id: config.id,
                lane_id,
                num_lanes,
                lease_ttl_ms: config.lease_ttl_ms,
                use_lsm: config.use_lsm,
                max_cached_inodes: config.max_cached_inodes,
                auto_split: config.auto_split,
                wal_checkpoint_bytes: config.wal_checkpoint_bytes,
                local_addr,
                session,
                incoming,
                drain_buf: Vec::new(),
                coord,
                store,
                snode_async,
                snode_completions: Vec::new(),
                shards: BTreeMap::new(),
                standby_shards: BTreeMap::new(),
                inflight_ops: HashMap::new(),
                dedupe: DedupeCache::new(DEDUPE_CACHE_CAP),
                fwd_tx,
                fwd_rx,
                pending_fwd_out: (0..num_lanes).map(|_| VecDeque::new()).collect(),
                pending_ctrl_cmds: VecDeque::new(),
                pending_admin: VecDeque::new(),
                ctrl_tx,
                ctrl_rx,
                lane_loads: vec![0u64; num_lanes],
                metrics: metrics.lane(lane_id),
                ops_total: 0,
                last_load_report: Instant::now(),
                chunk_seq: 1,
                seed_ms,
                events: Vec::new(),
            };

            let join = thread::Builder::new()
                .name(format!("lfsnode-lane-{lane_id}"))
                .spawn(move || {
                    reactor::pin_next_thread();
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
            joins,
            ctrl_join: Some(ctrl_join),
            metrics_join,
            lifecycle_log: Some(lifecycle_log),
            logger: Some(logger),
        })
    }

    /// Spawn a server from an already-constructed `LfsServer`.
    pub fn start(self) -> io::Result<LfsHandle> {
        Self::spawn(self.config)
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Inode, InodeMeta};
    use crate::shard::ShardEngine;
    use crate::wire::OP_LFS_CREATE;

    #[test]
    fn dedupe_cache_eviction_and_skip_rules() {
        let mut cache = DedupeCache::new(2);
        // Zero request_id is never cached.
        cache.insert(1, 0, Reply::ok(vec![1]));
        assert!(cache.get(1, 0).is_none());

        // CODE_NOT_OWNER, CODE_OVERLOADED, and CODE_FS_ERR are never cached.
        cache.insert(1, 10, Reply::err(CODE_NOT_OWNER, "not owner"));
        cache.insert(1, 11, Reply::err(CODE_OVERLOADED, "overloaded"));
        cache.insert(1, 12, Reply::err(CODE_FS_ERR, "transient fs err"));
        assert!(cache.get(1, 10).is_none());
        assert!(cache.get(1, 11).is_none());
        assert!(cache.get(1, 12).is_none());

        // Keyed by (shard_id, request_id): same request_id on different shards do not collide.
        cache.insert(1, 1, Reply::ok(vec![1]));
        cache.insert(2, 1, Reply::ok(vec![2]));
        assert_eq!(cache.get(1, 1), Some(Reply::ok(vec![1])));
        assert_eq!(cache.get(2, 1), Some(Reply::ok(vec![2])));

        // FIFO eviction at cap=2.
        cache.insert(1, 3, Reply::ok(vec![3]));
        assert!(cache.get(1, 1).is_none());
        assert_eq!(cache.get(2, 1), Some(Reply::ok(vec![2])));
        assert_eq!(cache.get(1, 3), Some(Reply::ok(vec![3])));

        // In-flight tracking is per-(shard_id, request_id) and cleared on insert/remove.
        cache.insert_inflight(1, 42);
        assert!(cache.is_inflight(1, 42));
        assert!(!cache.is_inflight(2, 42));
        cache.insert(1, 42, Reply::ok(vec![42]));
        assert!(!cache.is_inflight(1, 42));
        assert_eq!(cache.get(1, 42), Some(Reply::ok(vec![42])));
        cache.insert_inflight(1, 99);
        assert!(cache.is_inflight(1, 99));
        cache.remove_inflight(1, 99);
        assert!(!cache.is_inflight(1, 99));
    }

    #[test]
    fn dedupe_create_unlink_rename_returns_cached_reply_without_double_exec() {
        let mut inodes = BTreeMap::new();
        inodes.insert(
            1,
            Inode::new_dir(1, None, InodeMeta::new(0, 0, 0o755, 1), None),
        );
        let engine = ShardEngine {
            shard_id: 1,
            root_inode: 1,
            meta_pool_id: 1,
            leader_lfsnode: 1,
            lease_epoch: 1,
            log_writer: None,
            applied_lsn: 0,
            next_inode: 2,
            inode_hi: 1000,
            inodes,
            dir_entries: BTreeMap::new(),
        };
        let mut shard = LsmShard::new(engine);
        let mut dedupe = DedupeCache::new(DEDUPE_CACHE_CAP);

        fn dispatch(shard: &mut LsmShard, dedupe: &mut DedupeCache, req: FsRequest) -> Reply {
            let sid = request_shard_id(&req);
            let rid = req.request_id();
            if rid != 0 {
                if let Some(cached) = dedupe.get(sid, rid) {
                    return cached;
                }
            }
            let target = ReplyTarget {
                from_lane: None,
                peer_key: 1,
                request_id: 1,
                client_req_id: rid,
                shard_id: sid,
            };
            let reply = match shard.enqueue_mutation(req, target, 10) {
                Ok(()) => {
                    let m = shard.next_batch.last().expect("mutation enqueued");
                    Reply::ok(m.response.to_capnp())
                }
                Err(e) => LaneState::err_to_reply(e),
            };
            if rid != 0 {
                dedupe.insert(sid, rid, reply.clone());
            }
            reply
        }

        // Create twice with request_id = 100.
        let mk_create = || FsRequest::Create {
            shard_id: 1,
            parent: 1,
            name: "a.txt".into(),
            meta: InodeMeta::new(0, 0, 0o644, 10),
            now_ms: 10,
            request_id: 100,
        };
        let r1 = dispatch(&mut shard, &mut dedupe, mk_create());
        let next_ino_after_first = shard.engine.next_inode;
        let batch_len_after_first = shard.next_batch.len();
        let r2 = dispatch(&mut shard, &mut dedupe, mk_create());
        assert_eq!(r1, r2);
        assert_eq!(shard.engine.next_inode, next_ino_after_first);
        assert_eq!(shard.next_batch.len(), batch_len_after_first);
        match r1 {
            Reply::Ok { body } => {
                let resp = FsResponse::from_capnp(OP_LFS_CREATE, &body).unwrap();
                assert!(matches!(resp, FsResponse::Create(2)));
            }
            other => panic!("expected Ok reply for Create, got {other:?}"),
        }

        // Rename twice with request_id = 101.
        let mk_rename = || FsRequest::Rename {
            shard_id: 1,
            old_parent: 1,
            old_name: "a.txt".into(),
            new_parent: 1,
            new_name: "b.txt".into(),
            request_id: 101,
        };
        let rn1 = dispatch(&mut shard, &mut dedupe, mk_rename());
        let batch_len_after_rn = shard.next_batch.len();
        let rn2 = dispatch(&mut shard, &mut dedupe, mk_rename());
        assert_eq!(rn1, rn2);
        assert!(matches!(rn1, Reply::Ok { .. }));
        assert_eq!(shard.next_batch.len(), batch_len_after_rn);

        // Unlink twice with request_id = 102.
        let mk_unlink = || FsRequest::Unlink {
            shard_id: 1,
            parent: 1,
            name: "b.txt".into(),
            request_id: 102,
        };
        let u1 = dispatch(&mut shard, &mut dedupe, mk_unlink());
        let batch_len_after_u = shard.next_batch.len();
        let u2 = dispatch(&mut shard, &mut dedupe, mk_unlink());
        assert_eq!(u1, u2);
        assert!(matches!(u1, Reply::Ok { .. }));
        assert_eq!(shard.next_batch.len(), batch_len_after_u);
    }

    #[test]
    fn classify_lease_renewal_actions() {
        assert_eq!(classify_lease_renewal(3, 3), LeaseRenewalAction::Keep);
        assert_eq!(classify_lease_renewal(3, 4), LeaseRenewalAction::Reload);
        assert_eq!(classify_lease_renewal(3, 2), LeaseRenewalAction::IgnoreStale);
    }

    #[test]
    fn evict_shard_for_epoch_change_clears_frozen_and_fails_pending() {
        let mut inodes = BTreeMap::new();
        inodes.insert(
            1,
            Inode::new_dir(1, None, InodeMeta::new(0, 0, 0o755, 1), None),
        );
        let engine = ShardEngine {
            shard_id: 7,
            root_inode: 1,
            meta_pool_id: 1,
            leader_lfsnode: 1,
            lease_epoch: 2,
            log_writer: None,
            applied_lsn: 0,
            next_inode: 2,
            inode_hi: 1000,
            inodes,
            dir_entries: BTreeMap::new(),
        };
        let mut shard = LsmShard::new(engine);
        shard.frozen = true;
        let target = ReplyTarget {
            from_lane: None,
            peer_key: 1,
            request_id: 99,
            client_req_id: 99,
            shard_id: 7,
        };
        shard
            .enqueue_mutation(
                FsRequest::Create {
                    shard_id: 7,
                    parent: 1,
                    name: "blocked.txt".into(),
                    meta: InodeMeta::new(0, 0, 0o644, 10),
                    now_ms: 10,
                    request_id: 99,
                },
                target,
                10,
            )
            .expect_err("frozen shard rejects mutation");
        shard.frozen = false;
        shard
            .enqueue_mutation(
                FsRequest::Create {
                    shard_id: 7,
                    parent: 1,
                    name: "pending.txt".into(),
                    meta: InodeMeta::new(0, 0, 0o644, 10),
                    now_ms: 10,
                    request_id: 100,
                },
                target,
                10,
            )
            .expect("enqueue succeeds when unfrozen");
        shard.frozen = true;

        let mut shards = BTreeMap::new();
        shards.insert(7, shard);
        let mut inflight_ops = HashMap::new();
        let failed = evict_shard_for_epoch_change(
            &mut shards,
            &mut inflight_ops,
            7,
            "lease renewed at higher epoch",
        );
        assert!(shards.is_empty());
        assert_eq!(failed.len(), 1);
        assert!(matches!(
            failed[0].1,
            Reply::Err {
                code: CODE_NOT_OWNER,
                ..
            }
        ));
    }
}
