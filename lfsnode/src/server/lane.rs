//! Single-threaded non-blocking `io_uring` lane reactor state for `lfsnode`.
//!
//! Each `lfsnode-lane-<i>` thread exclusively owns:
//! - One `Arc<laneio::Ring>` + `eventfd` wakeup doorbell (zero `thread::sleep`).
//! - Inbound `shinkansen::Session<BatchIoUring>` attached to that ring.
//! - Outbound `AsyncCnodeClient` and `AsyncSnodeClient` attached to that ring.
//! - Owned `BTreeMap<FsShardId, Box<LsmShard>>` where `shard_id % N == lane_id`.
//! - Active per-shard `GenericFiber` tasks for cold open/promote, cold LSM reads,
//!   WAL rollover, LSM flush/checkpoint, and admin ops.
//! - Lane-local non-atomic `LaneMetrics` writer (zero RMW atomics on hot path).
//! - Lock-free `LaneLogger` (zero `eprintln!` inside the reactor loop).

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cnode::map::{ChunkId, ClusterMap};
use laneio::{ArmedDoorbell, Ring};
use morze_cnode_client::fiber_client::AsyncCnodeClient;
use morze_cnode_client::sansio::{CnodeCompletion, CnodeOpId};
use morze_logging::{LaneLogger, TAG_FAILOVER, TAG_SPLIT};
use morze_snode_client::{AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOpId, AsyncSnodeOutcome};
use reactor::fiber::{GenericFiber, GenericFiberStatus};
use reactor::{LaneMeshHandle, LaneQueue, WakeReceiver, WakeSender};
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{Event, HandlerOutcome, Reply, Request, RpcHandler};

use crate::lsm_shard::{BatchFlushOutcome, LsmShard, ReplyTarget};
use crate::metrics::LaneMetrics;
use crate::server::control::{ControlCmd, ControlEvent};
use crate::server::dedupe::{is_transient_reply, DedupeCache, DedupeKey};
use crate::server::fibers::{
    err_to_reply, shard_reply_to_rpc, FiberResult, LfsFiberOp, LfsFiberOutcome,
};
use crate::shard::ShardEngine;
use crate::shard_table::FsShardId;
use crate::wire::{FsRequest, CODE_FS_ERR, CODE_INVALID_ARG, CODE_NOT_OWNER, OP_LFS_STATUS};

pub(super) const MAX_NEXT_BATCH: usize = 1024;
pub(super) const MAX_SNODE_INFLIGHT: usize = 512;
pub(super) const MAX_SHARD_QUEUE: usize = 256;
pub(super) const LOAD_REPORT_INTERVAL: Duration = Duration::from_millis(500);
pub(super) const METRICS_FLUSH_INTERVAL: Duration = Duration::from_millis(50);
pub(super) const IDLE_WAIT_TIMEOUT_US: u64 = 5_000;
pub(super) const WAKE_USER_DATA: u64 = 0xFFFF_0000_0000_0001;
pub(super) const WAKE_CANCEL_USER_DATA: u64 = 0xFFFF_0000_0000_0011;

pub use reactor::unix_now_ms as now_ms;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LeaseRenewalAction {
    Keep,
    IgnoreStale,
    Reload,
}

#[inline]
pub(super) fn classify_lease_renewal(current_epoch: u64, renewed_epoch: u64) -> LeaseRenewalAction {
    if renewed_epoch > current_epoch {
        LeaseRenewalAction::Reload
    } else if renewed_epoch < current_epoch {
        LeaseRenewalAction::IgnoreStale
    } else {
        LeaseRenewalAction::Keep
    }
}

pub enum ForwardedMsg {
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

pub enum IncomingReq {
    Fs {
        peer_key: u64,
        request_id: u64,
        req: Box<FsRequest>,
    },
    Status {
        peer_key: u64,
        request_id: u64,
    },
}

/// Single-threaded request queue shared between `QueueHandler`s and a lane loop.
pub type LocalQueue = LaneQueue<IncomingReq>;

pub struct QueueHandler {
    pub op: u8,
    pub name: &'static str,
    pub queue: Arc<LocalQueue>,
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
                        req: Box::new(parsed),
                    });
                    HandlerOutcome::Pending
                }
                Err(msg) => HandlerOutcome::Reply(Reply::err_owned(CODE_FS_ERR, msg)),
            }
        }
    }
}

pub(super) fn is_admin_op(req: &FsRequest) -> bool {
    matches!(
        req,
        FsRequest::Checkpoint { .. }
            | FsRequest::SplitSubtree { .. }
            | FsRequest::PrepareMerge { .. }
            | FsRequest::CompleteMerge { .. }
            | FsRequest::AbortMerge { .. }
    )
}

pub struct LaneState {
    pub id: u64,
    pub lane_id: usize,
    pub num_lanes: usize,
    pub lease_ttl_ms: u64,
    pub use_lsm: bool,
    pub max_cached_inodes: Option<usize>,
    pub auto_split: bool,
    pub wal_checkpoint_bytes: u64,
    pub merge_timeout_ms: u64,
    pub local_addr: std::net::SocketAddr,
    pub ring: Arc<Ring>,
    pub session: Session<BatchIoUring>,
    pub incoming: Arc<LocalQueue>,
    pub drain_buf: Vec<IncomingReq>,
    pub cnode_async: AsyncCnodeClient,
    pub cnode_completions: Vec<CnodeCompletion>,
    pub snode_async: AsyncSnodeClient,
    pub snode_completions: Vec<AsyncSnodeCompletion>,
    pub cached_map: Option<Arc<ClusterMap>>,
    pub shards: BTreeMap<FsShardId, Box<LsmShard>>,
    pub standby_shards: BTreeMap<FsShardId, ShardEngine>,
    pub fibers: HashMap<FsShardId, GenericFiber<LfsFiberOp, LfsFiberOutcome, FiberResult>>,
    pub cnode_op_to_shard: HashMap<CnodeOpId, FsShardId>,
    pub snode_fiber_op_to_shard: HashMap<AsyncSnodeOpId, FsShardId>,
    pub shard_queues: HashMap<FsShardId, VecDeque<(FsRequest, ReplyTarget)>>,
    pub dirty_shards: VecDeque<FsShardId>,
    pub dirty_shard_set: HashSet<FsShardId>,
    pub dirty_auto_splits: VecDeque<(FsShardId, crate::shard_table::InodeId)>,
    pub wal_inflight_ops: HashMap<AsyncSnodeOpId, FsShardId>,
    pub deferred_wal_completions: HashMap<FsShardId, Vec<AsyncSnodeCompletion>>,
    pub inflight_dedupe: HashMap<(Option<usize>, u64, u64), DedupeKey>,
    pub dedupe: DedupeCache,
    pub mesh: LaneMeshHandle<ForwardedMsg>,
    pub fwd_drain_buf: Vec<ForwardedMsg>,
    pub ctrl_tx: WakeSender<ControlCmd>,
    pub ctrl_rx: WakeReceiver<ControlEvent>,
    pub lane_loads: Vec<u64>,
    pub metrics: LaneMetrics,
    pub logger: LaneLogger,
    pub ops_total: u64,
    pub last_load_report: Instant,
    pub last_metrics_flush: Instant,
    pub chunk_seq: u64,
    pub seed_ms: u64,
    pub events: Vec<Event>,
    // Declared last so `ring` and attached clients drop before the eventfd closes.
    pub wake: ArmedDoorbell,
}

impl LaneState {
    #[inline]
    pub(super) fn owner_lane(&self, shard_id: FsShardId) -> usize {
        (shard_id as usize) % self.num_lanes
    }

    pub(super) fn next_chunk_id(&mut self) -> ChunkId {
        let seq = self.chunk_seq;
        self.chunk_seq = self.chunk_seq.wrapping_add(1);
        ((self.id as ChunkId) << 96)
            | ((self.lane_id as ChunkId) << 80)
            | ((self.seed_ms as ChunkId) << 32)
            | (seq as ChunkId)
    }

    #[inline]
    pub(super) fn schedule_dirty_shard(&mut self, shard_id: FsShardId) {
        if self.dirty_shard_set.insert(shard_id) {
            self.dirty_shards.push_back(shard_id);
        }
    }

    pub(super) fn drain_dirty_shards(&mut self, now: u64) -> bool {
        let count = self.dirty_shards.len();
        let mut did_work = false;
        for _ in 0..count {
            let Some(shard_id) = self.dirty_shards.pop_front() else {
                break;
            };
            self.dirty_shard_set.remove(&shard_id);
            if !self.shards.contains_key(&shard_id) || self.fibers.contains_key(&shard_id) {
                continue;
            }
            let can_submit = self.snode_async.in_flight() < MAX_SNODE_INFLIGHT;
            let has_queue = self.shard_queues.contains_key(&shard_id);
            if can_submit {
                self.try_flush_shard(shard_id, now);
                did_work = true;
            }
            if !self.fibers.contains_key(&shard_id) && has_queue {
                self.drain_shard_queue(shard_id, now);
                did_work = true;
            }
            if !self.fibers.contains_key(&shard_id)
                && self
                    .shards
                    .get(&shard_id)
                    .is_some_and(|s| s.has_pending_work() && s.pending_batch.is_none())
            {
                self.schedule_dirty_shard(shard_id);
            }
        }
        let split_count = self.dirty_auto_splits.len();
        for _ in 0..split_count {
            let Some((shard_id, dir)) = self.dirty_auto_splits.pop_front() else {
                break;
            };
            if self.shards.contains_key(&shard_id) && !self.fibers.contains_key(&shard_id) {
                self.maybe_auto_split(shard_id, dir, now);
                did_work = true;
            }
        }
        did_work
    }

    pub(super) fn has_pending_rings(&self) -> bool {
        if !self.ctrl_rx.is_empty() {
            return true;
        }
        if !self.dirty_auto_splits.is_empty() {
            return true;
        }
        if !self.dirty_shards.is_empty()
            && (self.snode_async.in_flight() < MAX_SNODE_INFLIGHT
                || self
                    .dirty_shards
                    .iter()
                    .any(|sid| self.shard_queues.contains_key(sid)))
        {
            return true;
        }
        self.mesh.has_pending_rx()
    }

    pub(super) fn enqueue_fwd(&mut self, dst_lane: usize, msg: ForwardedMsg) -> bool {
        self.mesh.send(dst_lane, msg).is_ok()
    }

    pub(super) fn flush_fwd_out(&mut self) -> bool {
        self.mesh.flush_pending() > 0
    }

    pub(super) fn push_ctrl_cmd(&mut self, cmd: ControlCmd, critical: bool) {
        if !critical {
            if self.ctrl_tx.pending_overflow() > 0 || self.ctrl_tx.try_send(cmd).is_err() {
                self.metrics.inc_overloaded();
            }
            return;
        }
        let prev_overflow = self.ctrl_tx.pending_overflow();
        match self.ctrl_tx.send(cmd) {
            Ok(()) => {
                if self.ctrl_tx.pending_overflow() > prev_overflow {
                    self.metrics.inc_overloaded();
                }
            }
            Err(_dropped) => {
                self.metrics.inc_overloaded();
            }
        }
    }

    pub(super) fn flush_ctrl_cmds(&mut self) -> bool {
        self.ctrl_tx.flush() > 0
    }

    pub(super) fn send_reply(&mut self, target: ReplyTarget, reply: Reply, now: u64) {
        let inflight_key = (target.from_lane, target.peer_key, target.request_id);
        if let Some(dkey) = self.inflight_dedupe.remove(&inflight_key) {
            self.dedupe.remove_inflight(dkey);
            if !is_transient_reply(&reply) {
                self.dedupe.insert(dkey, reply.clone());
            }
        }
        match target.from_lane {
            None => {
                let _ = self.session.complete_by_key(
                    target.peer_key,
                    target.request_id,
                    HandlerOutcome::Reply(reply),
                    now,
                    &mut self.events,
                );
            }
            Some(src_lane) => {
                let msg = ForwardedMsg::Reply {
                    peer_key: target.peer_key,
                    request_id: target.request_id,
                    reply,
                };
                if !self.enqueue_fwd(src_lane, msg) {
                    self.metrics.inc_fwd_reply_drops();
                }
            }
        }
    }

    pub(super) fn evict_shard(&mut self, shard_id: FsShardId, reason: &str, now: u64) {
        self.fibers.remove(&shard_id);
        self.dirty_shard_set.remove(&shard_id);
        self.deferred_wal_completions.remove(&shard_id);
        self.cnode_op_to_shard.retain(|_, &mut sid| sid != shard_id);
        self.snode_fiber_op_to_shard
            .retain(|_, &mut sid| sid != shard_id);
        if let Some(mut shard) = self.shards.remove(&shard_id) {
            shard.frozen = false;
            shard.merge_deadline_ms = 0;
            if let Some(op_id) = shard.in_flight_op_id() {
                self.wal_inflight_ops.remove(&op_id);
            }
            for (target, sr) in shard.fail_all_pending(CODE_NOT_OWNER, reason) {
                self.send_reply(target, shard_reply_to_rpc(sr), now);
            }
        }
        if let Some(mut q) = self.shard_queues.remove(&shard_id) {
            while let Some((_req, target)) = q.pop_front() {
                self.send_reply(
                    target,
                    Reply::err_owned(CODE_NOT_OWNER, reason.to_string()),
                    now,
                );
            }
        }
        self.push_ctrl_cmd(ControlCmd::UntrackShard { shard_id }, true);
    }

    pub(super) fn start_fiber(
        &mut self,
        shard_id: FsShardId,
        mut fiber: GenericFiber<LfsFiberOp, LfsFiberOutcome, FiberResult>,
        now: u64,
    ) {
        self.metrics.inc_fiber_ops();
        let status = fiber.start();
        self.advance_fiber(shard_id, fiber, status, now);
    }

    pub(super) fn advance_fiber(
        &mut self,
        shard_id: FsShardId,
        mut fiber: GenericFiber<LfsFiberOp, LfsFiberOutcome, FiberResult>,
        mut status: GenericFiberStatus<LfsFiberOp, FiberResult>,
        now: u64,
    ) {
        loop {
            match status {
                GenericFiberStatus::Done(result) => {
                    self.handle_fiber_done(result, now);
                    return;
                }
                GenericFiberStatus::Waiting(LfsFiberOp::Cnode(op)) => {
                    let op_id = self.cnode_async.submit(op, now);
                    self.cnode_op_to_shard.insert(op_id, shard_id);
                    self.fibers.insert(shard_id, fiber);
                    return;
                }
                GenericFiberStatus::Waiting(LfsFiberOp::Snode(op)) => {
                    match op.submit_to(&mut self.snode_async, now) {
                        Ok(op_id) => {
                            self.snode_fiber_op_to_shard.insert(op_id, shard_id);
                            self.fibers.insert(shard_id, fiber);
                            return;
                        }
                        Err(err) => {
                            status =
                                fiber.resume(LfsFiberOutcome::Snode(AsyncSnodeOutcome::Error(err)));
                        }
                    }
                }
            }
        }
    }

    pub(super) fn drain_deferred_wal_completions(&mut self, shard_id: FsShardId, now: u64) {
        let Some(comps) = self.deferred_wal_completions.remove(&shard_id) else {
            return;
        };
        let mut iter = comps.into_iter();
        while let Some(comp) = iter.next() {
            if !self.shards.contains_key(&shard_id) {
                if self.fibers.contains_key(&shard_id) {
                    let mut rest = Vec::with_capacity(iter.len() + 1);
                    rest.push(comp);
                    rest.extend(iter);
                    self.deferred_wal_completions.insert(shard_id, rest);
                }
                return;
            }
            self.apply_wal_completion(shard_id, comp, now);
        }
    }

    fn handle_fiber_done(&mut self, result: FiberResult, now: u64) {
        match result {
            FiberResult::Opened { shard_id, result } => match *result {
                Ok((shard, lease_epoch, map)) => {
                    self.snode_async.update_map(map.clone());
                    self.cached_map = Some(Arc::new(map));
                    self.shards.insert(shard_id, shard);
                    self.push_ctrl_cmd(
                        ControlCmd::TrackShard {
                            lane_id: self.lane_id,
                            shard_id,
                            lease_epoch,
                        },
                        true,
                    );
                    self.drain_deferred_wal_completions(shard_id, now);
                    self.schedule_dirty_shard(shard_id);
                }
                Err((err, refreshed_standby)) => {
                    if let Some(sb) = refreshed_standby {
                        self.standby_shards.insert(shard_id, sb);
                    }
                    let reply = err_to_reply(err);
                    if let Some(mut q) = self.shard_queues.remove(&shard_id) {
                        while let Some((_req, target)) = q.pop_front() {
                            self.send_reply(target, reply.clone(), now);
                        }
                    }
                }
            },
            FiberResult::ColdRead {
                shard_id,
                shard,
                target,
                reply,
                hit,
            } => {
                if hit {
                    self.metrics.inc_hot_cache_hits();
                } else {
                    self.metrics.inc_hot_cache_misses();
                }
                self.shards.insert(shard_id, shard);
                self.drain_deferred_wal_completions(shard_id, now);
                self.send_reply(target, reply, now);
                self.schedule_dirty_shard(shard_id);
            }
            FiberResult::MutationWithStore {
                shard_id,
                shard,
                target,
                result,
                auto_split_dir,
            } => {
                self.shards.insert(shard_id, shard);
                match result {
                    Ok(()) => {
                        self.metrics.inc_writes();
                        if let Some(dir) = auto_split_dir {
                            self.dirty_auto_splits.push_back((shard_id, dir));
                        }
                    }
                    Err(e) => {
                        self.send_reply(target, err_to_reply(e), now);
                    }
                }
                self.drain_deferred_wal_completions(shard_id, now);
                self.schedule_dirty_shard(shard_id);
            }
            FiberResult::RolledWal {
                shard_id,
                mut shard,
                result,
                retry_pending,
            } => {
                if result.is_ok() && retry_pending {
                    match shard.retry_pending_on_new_segment(&mut self.snode_async, now) {
                        Ok(BatchFlushOutcome::Submitted(new_op_id)) => {
                            self.metrics.inc_snode_retries();
                            self.wal_inflight_ops.insert(new_op_id, shard_id);
                            self.shards.insert(shard_id, shard);
                            self.drain_deferred_wal_completions(shard_id, now);
                            self.schedule_dirty_shard(shard_id);
                            return;
                        }
                        Ok(BatchFlushOutcome::RecordTooLarge) => {
                            let msg = format!(
                                "WAL record exceeds max RPC payload size ({} bytes)",
                                morze_log::DEFAULT_MAX_RPC_BYTES
                            );
                            for (target, sr) in
                                shard.fail_oversized_head_mutation(CODE_INVALID_ARG, &msg)
                            {
                                self.send_reply(target, shard_reply_to_rpc(sr), now);
                            }
                        }
                        Ok(BatchFlushOutcome::SegmentFull) | Ok(BatchFlushOutcome::Idle) => {}
                        Err(err) => {
                            let msg = err.to_string();
                            for (target, sr) in shard.fail_all_pending(CODE_FS_ERR, &msg) {
                                self.send_reply(target, shard_reply_to_rpc(sr), now);
                            }
                        }
                    }
                }
                if let Err(err) = result {
                    let msg = err.to_string();
                    for (target, sr) in shard.fail_all_pending(CODE_FS_ERR, &msg) {
                        self.send_reply(target, shard_reply_to_rpc(sr), now);
                    }
                }
                self.shards.insert(shard_id, shard);
                self.drain_deferred_wal_completions(shard_id, now);
                self.schedule_dirty_shard(shard_id);
            }
            FiberResult::FlushedAndCheckpointed {
                shard_id,
                mut shard,
                stale_lease,
                checkpoint_error,
                lsm_mirror_error,
                needs_compaction,
            } => {
                if checkpoint_error {
                    self.metrics.inc_checkpoint_errors();
                    self.metrics.flush();
                    self.logger.warn(
                        now.saturating_mul(1000),
                        TAG_FAILOVER,
                        shard_id,
                        0,
                        self.id as i64,
                        0,
                        "checkpoint failed; WAL retained",
                    );
                }
                if lsm_mirror_error {
                    self.metrics.inc_lsm_mirror_errors();
                }
                if stale_lease {
                    self.shards.insert(shard_id, shard);
                    self.evict_shard(shard_id, "stale lease during flush/checkpoint", now);
                    return;
                }
                let compact_cmd = if needs_compaction && !shard.compact_inflight {
                    shard.compact_inflight = true;
                    Some(ControlCmd::CompactLsm {
                        lane_id: self.lane_id,
                        shard_id,
                        meta_pool_id: shard.engine.meta_pool_id,
                        lease_epoch: shard.engine.lease_epoch,
                    })
                } else {
                    None
                };
                self.shards.insert(shard_id, shard);
                if let Some(cmd) = compact_cmd {
                    self.push_ctrl_cmd(cmd, true);
                }
                self.drain_deferred_wal_completions(shard_id, now);
                self.schedule_dirty_shard(shard_id);
            }
            FiberResult::AdminDone {
                shard_id,
                mut shard,
                target,
                reply,
                stale_lease,
                checkpoint_error,
                split_completed,
                was_split,
            } => {
                if was_split {
                    shard.heat.mark_split_finished();
                }
                if checkpoint_error {
                    self.metrics.inc_checkpoint_errors();
                    self.metrics.flush();
                    self.logger.warn(
                        now.saturating_mul(1000),
                        TAG_FAILOVER,
                        shard_id,
                        0,
                        self.id as i64,
                        0,
                        "admin checkpoint failed; WAL retained",
                    );
                }
                if split_completed {
                    self.metrics.inc_splits_completed();
                    self.metrics.flush();
                    self.logger.info(
                        now.saturating_mul(1000),
                        TAG_SPLIT,
                        shard_id,
                        0,
                        self.id as i64,
                        0,
                        "subtree split completed",
                    );
                }
                self.shards.insert(shard_id, shard);
                if !(target.from_lane.is_none() && target.peer_key == 0 && target.request_id == 0) {
                    self.send_reply(target, reply, now);
                }
                if stale_lease {
                    self.evict_shard(shard_id, "stale lease during admin op", now);
                    return;
                }
                self.drain_deferred_wal_completions(shard_id, now);
                self.schedule_dirty_shard(shard_id);
            }
            FiberResult::MergeAutoAborted {
                shard_id,
                shard,
                stale_lease,
                error,
            } => {
                self.shards.insert(shard_id, shard);
                if stale_lease {
                    let reason = error
                        .as_deref()
                        .unwrap_or("stale lease during merge auto-abort");
                    self.evict_shard(shard_id, reason, now);
                    return;
                }
                if let Some(msg) = error {
                    if let Some(mut q) = self.shard_queues.remove(&shard_id) {
                        while let Some((_req, target)) = q.pop_front() {
                            self.send_reply(
                                target,
                                Reply::err_owned(CODE_NOT_OWNER, msg.clone()),
                                now,
                            );
                        }
                    }
                    self.drain_deferred_wal_completions(shard_id, now);
                    return;
                }
                self.drain_deferred_wal_completions(shard_id, now);
                self.schedule_dirty_shard(shard_id);
            }
        }
    }
}
