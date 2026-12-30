//! Request dispatch, WAL completion, control events, and main reactor loop
//! for [`LaneState`].

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

use morze_logging::{TAG_LEASE, TAG_LIFECYCLE};
use morze_snode_client::{
    AsyncSnodeCompletion, AsyncSnodeOutcome, SnodeClientError, CODE_SEALED, CODE_STALE_EPOCH,
};
use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, CODE_OVERLOADED};

use crate::lsm_shard::{request_shard_id, BatchFlushOutcome, ReplyTarget};
use crate::server::control::{ControlCmd, ControlEvent};
use crate::server::dedupe::DedupeKey;
use crate::server::fibers::{
    err_to_reply, shard_reply_to_rpc, spawn_admin_fiber, spawn_auto_abort_merge_fiber,
    spawn_cold_read_fiber, spawn_flush_and_checkpoint_fiber, spawn_mutation_with_store_fiber,
    spawn_open_shard_fiber, spawn_roll_wal_fiber,
};
use crate::server::lane::{
    classify_lease_renewal, is_admin_op, now_ms, ForwardedMsg, IncomingReq, LaneState,
    LeaseRenewalAction, IDLE_WAIT_TIMEOUT_US, LOAD_REPORT_INTERVAL, MAX_NEXT_BATCH,
    MAX_SHARD_QUEUE, MAX_SNODE_INFLIGHT, METRICS_FLUSH_INTERVAL,
};
use crate::shard_table::{FsShardId, InodeId};
use crate::wire::{
    FsRequest, FsResponse, LfsStatus, CODE_FS_ERR, CODE_INVALID_ARG, CODE_NOT_OWNER,
    MORZE_PROTOCOL_VERSION,
};

impl LaneState {
    pub(super) fn drain_shard_queue(&mut self, shard_id: FsShardId, now: u64) {
        let mut remaining = self.shard_queues.get(&shard_id).map_or(0, |q| q.len());
        while remaining > 0 && !self.fibers.contains_key(&shard_id) {
            remaining -= 1;
            let next = self
                .shard_queues
                .get_mut(&shard_id)
                .and_then(|q| q.pop_front());
            let Some((req, target)) = next else {
                self.shard_queues.remove(&shard_id);
                break;
            };
            if is_admin_op(&req)
                && self
                    .shards
                    .get(&shard_id)
                    .is_some_and(|s| s.has_pending_work())
            {
                self.shard_queues
                    .entry(shard_id)
                    .or_default()
                    .push_front((req, target));
                self.try_flush_shard(shard_id, now);
                break;
            }
            self.dispatch_local_fs_inner(req, target, now);
        }
        if self.shard_queues.get(&shard_id).is_some_and(|q| q.is_empty()) {
            self.shard_queues.remove(&shard_id);
        }
    }

    pub(super) fn maybe_auto_split(&mut self, shard_id: FsShardId, dir_inode: InodeId, now: u64) {
        if !self.auto_split || self.fibers.contains_key(&shard_id) {
            return;
        }
        let Some(shard) = self.shards.get_mut(&shard_id) else {
            return;
        };
        if dir_inode == shard.engine.root_inode || shard.frozen {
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
        let Some(candidate) = shard.heat.maybe_emit_split(
            shard_id,
            dir_inode,
            threshold,
            shard_id.saturating_add(1),
            self.num_lanes,
            &self.lane_loads,
            now,
        ) else {
            return;
        };
        let Some(dir_name) = shard
            .engine
            .dir_entries
            .range((parent_id, String::new())..)
            .take_while(|((p, _), _)| *p == parent_id)
            .find_map(|((_, name), entry)| match entry {
                morze_lfs_proto::DirEntry::Inode(id) if *id == candidate.dir_inode => {
                    Some(name.clone())
                }
                _ => None,
            })
        else {
            return;
        };
        let req = FsRequest::SplitSubtree {
            shard_id,
            parent: parent_id,
            name: dir_name,
            child_shard_id: candidate.target_child_shard,
        };
        let target = ReplyTarget {
            from_lane: None,
            peer_key: 0,
            request_id: 0,
            client_req_id: 0,
            shard_id,
        };
        if shard.has_pending_work() {
            let q = self.shard_queues.entry(shard_id).or_default();
            if q.len() < MAX_SHARD_QUEUE {
                shard.heat.mark_split_started(now);
                q.push_back((req, target));
            }
            return;
        }
        shard.heat.mark_split_started(now);
        if let Some(shard_box) = self.shards.remove(&shard_id) {
            let chunk_id = self.next_chunk_id();
            let map = self.cached_map.clone();
            let fiber = spawn_admin_fiber(
                shard_id,
                shard_box,
                req,
                target,
                chunk_id,
                self.num_lanes,
                self.merge_timeout_ms,
                map,
            );
            self.start_fiber(shard_id, fiber, now);
        }
    }

    pub(super) fn try_flush_shard(&mut self, shard_id: FsShardId, now: u64) {
        if self.fibers.contains_key(&shard_id) {
            return;
        }
        let Some(shard) = self.shards.get_mut(&shard_id) else {
            return;
        };
        if !shard.has_pending_work() || shard.pending_batch.is_some() {
            return;
        }
        if self.snode_async.in_flight() >= MAX_SNODE_INFLIGHT {
            return;
        }
        match shard.try_flush_next_batch(&mut self.snode_async, now) {
            Ok(BatchFlushOutcome::Submitted(op_id)) => {
                self.metrics.inc_group_commit_batches();
                self.wal_inflight_ops.insert(op_id, shard_id);
            }
            Ok(BatchFlushOutcome::SegmentFull) => {
                let offset = shard.engine.active_wal_offset();
                if shard.engine.log_writer.is_some() && offset > 0 {
                    if let Some(shard_box) = self.shards.remove(&shard_id) {
                        let map = self.cached_map.clone();
                        let fiber = spawn_roll_wal_fiber(shard_id, shard_box, false, map);
                        self.start_fiber(shard_id, fiber, now);
                    }
                } else {
                    let msg = if shard.engine.log_writer.is_none() {
                        "WAL segment full; no log writer"
                    } else {
                        "WAL record cannot fit in an empty segment"
                    };
                    let failed = shard.fail_oversized_head_mutation(CODE_INVALID_ARG, msg);
                    let has_more = shard.has_pending_work();
                    for (target, sr) in failed {
                        self.send_reply(target, shard_reply_to_rpc(sr), now);
                    }
                    if has_more {
                        self.schedule_dirty_shard(shard_id);
                    }
                }
            }
            Ok(BatchFlushOutcome::RecordTooLarge) => {
                let msg = format!(
                    "WAL record exceeds max RPC payload size ({} bytes)",
                    morze_log::DEFAULT_MAX_RPC_BYTES
                );
                let failed = shard.fail_oversized_head_mutation(CODE_INVALID_ARG, &msg);
                let has_more = shard.has_pending_work();
                for (target, sr) in failed {
                    self.send_reply(target, shard_reply_to_rpc(sr), now);
                }
                if has_more {
                    self.schedule_dirty_shard(shard_id);
                }
            }
            Ok(BatchFlushOutcome::Idle) => {}
            Err(err) => {
                let msg = err.to_string();
                self.evict_shard(shard_id, &msg, now);
            }
        }
    }

    fn handle_wal_completion(&mut self, comp: AsyncSnodeCompletion, now: u64) {
        let Some(shard_id) = self.wal_inflight_ops.remove(&comp.op_id) else {
            return;
        };
        self.apply_wal_completion(shard_id, comp, now);
    }

    pub(super) fn apply_wal_completion(
        &mut self,
        shard_id: FsShardId,
        comp: AsyncSnodeCompletion,
        now: u64,
    ) {
        if !self.shards.contains_key(&shard_id) {
            if self.fibers.contains_key(&shard_id) {
                self.deferred_wal_completions
                    .entry(shard_id)
                    .or_default()
                    .push(comp);
            }
            return;
        }
        if let AsyncSnodeOutcome::Error(err) = &comp.outcome {
            let recoverable = !matches!(
                err,
                SnodeClientError::Rpc { code, .. }
                    if *code == CODE_SEALED || *code == CODE_STALE_EPOCH
            );
            let can_retry = self
                .shards
                .get(&shard_id)
                .is_some_and(|s| s.pending_can_retry());
            if recoverable && can_retry {
                if let Some(shard_box) = self.shards.remove(&shard_id) {
                    let map = self.cached_map.clone();
                    let fiber = spawn_roll_wal_fiber(shard_id, shard_box, true, map);
                    self.start_fiber(shard_id, fiber, now);
                    return;
                }
            }
        }
        let Some(shard) = self.shards.get_mut(&shard_id) else {
            return;
        };
        let (mut outcome, is_ok_comp) = match comp.outcome {
            AsyncSnodeOutcome::AppendOk { new_len, .. } => {
                (shard.complete_pending_ok(new_len), true)
            }
            AsyncSnodeOutcome::Error(err) => (shard.complete_pending_err(&err), false),
            other => (
                shard.complete_pending_err(&SnodeClientError::Rpc {
                    code: CODE_FS_ERR,
                    message: format!("unexpected WAL append outcome: {other:?}"),
                }),
                false,
            ),
        };

        for _ in 0..outcome.lsm_mirror_errors {
            self.metrics.inc_lsm_mirror_errors();
        }
        let mut replies = std::mem::take(&mut outcome.replies);
        for (target, sr) in replies.drain(..) {
            self.send_reply(target, shard_reply_to_rpc(sr), now);
        }
        if let Some(shard) = self.shards.get_mut(&shard_id) {
            shard.reclaim_replies(replies);
        }
        if outcome.evict_shard {
            self.logger.warn(
                now.saturating_mul(1000),
                TAG_LEASE,
                shard_id,
                u64::from(is_ok_comp),
                self.id as i64,
                0,
                if is_ok_comp {
                    "evicting shard after WAL AppendOk commit_prepared_append/LSM failure"
                } else {
                    "evicting shard after fenced WAL append error"
                },
            );
            self.evict_shard(shard_id, "WAL batch failed", now);
            return;
        }

        let (need_flush, need_ckpt) = self
            .shards
            .get(&shard_id)
            .map(|s| {
                let f = !s.compact_inflight && s.lsm_should_flush();
                let c = self.wal_checkpoint_bytes > 0
                    && s.engine.active_wal_offset() >= self.wal_checkpoint_bytes;
                (f, c)
            })
            .unwrap_or((false, false));

        if (need_flush || need_ckpt) && !self.fibers.contains_key(&shard_id) {
            if let Some(shard_box) = self.shards.remove(&shard_id) {
                let ckpt = if need_ckpt {
                    Some(self.next_chunk_id())
                } else {
                    None
                };
                let map = self.cached_map.clone();
                let fiber =
                    spawn_flush_and_checkpoint_fiber(shard_id, shard_box, ckpt, need_flush, map);
                self.start_fiber(shard_id, fiber, now);
                return;
            }
        }

        self.try_flush_shard(shard_id, now);
        self.drain_shard_queue(shard_id, now);
    }

    fn handle_ctrl_event(&mut self, evt: ControlEvent, now: u64) {
        match evt {
            ControlEvent::LeaseLost(sid) => {
                self.logger.warn(
                    now.saturating_mul(1000),
                    TAG_LEASE,
                    sid,
                    0,
                    self.id as i64,
                    0,
                    "evicting shard on lease loss",
                );
                self.evict_shard(sid, "lease lost", now);
            }
            ControlEvent::LeaseRenewed {
                shard_id,
                lease_epoch,
            } => {
                if let Some(shard) = self.shards.get(&shard_id) {
                    match classify_lease_renewal(shard.engine.lease_epoch, lease_epoch) {
                        LeaseRenewalAction::Reload => {
                            self.logger.info(
                                now.saturating_mul(1000),
                                TAG_LEASE,
                                shard_id,
                                lease_epoch,
                                self.id as i64,
                                0,
                                "lease epoch advanced; evicting shard for reload",
                            );
                            self.evict_shard(shard_id, "lease epoch advanced; reloading", now);
                        }
                        LeaseRenewalAction::Keep | LeaseRenewalAction::IgnoreStale => {}
                    }
                }
            }
            ControlEvent::MergeAutoAborted {
                shard_id,
                aborted_deadline_ms,
            } => {
                if let Some(shard) = self.shards.get_mut(&shard_id) {
                    if shard.merge_deadline_ms == aborted_deadline_ms {
                        shard.frozen = false;
                        shard.merge_deadline_ms = 0;
                    }
                }
            }
            ControlEvent::StandbyUpdate { shard_id, engine } => {
                if !self.shards.contains_key(&shard_id) {
                    self.standby_shards.insert(shard_id, *engine);
                }
            }
            ControlEvent::StandbyRemove(shard_id) => {
                self.standby_shards.remove(&shard_id);
            }
            ControlEvent::ClusterMap(map) => {
                self.snode_async.update_map(map.clone());
                self.cached_map = Some(Arc::new(map));
            }
            ControlEvent::LaneLoads(loads) => {
                if loads.len() == self.num_lanes {
                    self.lane_loads = loads;
                }
            }
            ControlEvent::LsmCompacted { shard_id, manifest } => {
                let mut flush_now = false;
                if let Some(shard) = self.shards.get_mut(&shard_id) {
                    shard.compact_inflight = false;
                    if let (Some((m, manifest_version)), Some(lsm)) = (manifest, shard.lsm_mut()) {
                        lsm.apply_compacted_manifest(m, manifest_version);
                    }
                    flush_now = !shard.has_pending_work() && shard.lsm_should_flush();
                }
                if flush_now && !self.fibers.contains_key(&shard_id) {
                    if let Some(shard_box) = self.shards.remove(&shard_id) {
                        let map = self.cached_map.clone();
                        let fiber =
                            spawn_flush_and_checkpoint_fiber(shard_id, shard_box, None, true, map);
                        self.start_fiber(shard_id, fiber, now);
                    }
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
                req,
            } => {
                let req = *req;
                let shard_id = request_shard_id(&req);
                let owner = self.owner_lane(shard_id);
                if owner != self.lane_id {
                    let msg = ForwardedMsg::Request {
                        from_lane: self.lane_id,
                        req,
                        peer_key,
                        request_id,
                    };
                    if !self.enqueue_fwd(owner, msg) {
                        self.metrics.inc_overloaded();
                        self.send_reply(
                            ReplyTarget {
                                from_lane: None,
                                peer_key,
                                request_id,
                                client_req_id: 0,
                                shard_id,
                            },
                            Reply::err(CODE_OVERLOADED, "forwarding queue full"),
                            now,
                        );
                    }
                } else {
                    self.dispatch_local_fs(
                        req,
                        ReplyTarget {
                            from_lane: None,
                            peer_key,
                            request_id,
                            client_req_id: 0,
                            shard_id,
                        },
                        now,
                    );
                }
            }
        }
    }

    fn dispatch_local_fs(&mut self, req: FsRequest, target: ReplyTarget, now: u64) {
        let shard_id = request_shard_id(&req);
        if self.fibers.contains_key(&shard_id)
            || self.shard_queues.get(&shard_id).is_some_and(|q| !q.is_empty())
        {
            let q = self.shard_queues.entry(shard_id).or_default();
            if q.len() >= MAX_SHARD_QUEUE {
                self.metrics.inc_overloaded();
                self.send_reply(
                    target,
                    Reply::err(CODE_OVERLOADED, "shard fiber queue full"),
                    now,
                );
            } else {
                q.push_back((req, target));
            }
            return;
        }
        self.dispatch_local_fs_inner(req, target, now);
    }

    fn dispatch_local_fs_inner(&mut self, req: FsRequest, target: ReplyTarget, now: u64) {
        self.ops_total = self.ops_total.wrapping_add(1);
        self.metrics.inc_ops();
        let shard_id = request_shard_id(&req);

        if self.fibers.contains_key(&shard_id) {
            let q = self.shard_queues.entry(shard_id).or_default();
            if q.len() >= MAX_SHARD_QUEUE {
                self.metrics.inc_overloaded();
                self.send_reply(
                    target,
                    Reply::err(CODE_OVERLOADED, "shard fiber queue full"),
                    now,
                );
            } else {
                q.push_back((req, target));
            }
            return;
        }

        if !self.shards.contains_key(&shard_id) {
            self.shard_queues
                .entry(shard_id)
                .or_default()
                .push_back((req, target));
            let standby = self.standby_shards.remove(&shard_id);
            let fiber = spawn_open_shard_fiber(
                shard_id,
                self.id,
                self.lease_ttl_ms,
                now,
                self.use_lsm,
                self.max_cached_inodes,
                standby,
            );
            self.start_fiber(shard_id, fiber, now);
            return;
        }

        let client_req_id = req.request_id();
        let dkey =
            DedupeKey::from_request(shard_id, req.client_id(), target.peer_key, client_req_id);
        if client_req_id != 0 {
            if let Some(cached) = self.dedupe.get(dkey) {
                self.send_reply(target, cached, now);
                return;
            }
            if self.dedupe.is_inflight(dkey) {
                self.metrics.inc_overloaded();
                self.send_reply(
                    target,
                    Reply::err(CODE_OVERLOADED, "request already in flight"),
                    now,
                );
                return;
            }
        }

        if is_admin_op(&req) {
            let has_wal = self
                .shards
                .get(&shard_id)
                .is_some_and(|s| s.has_pending_work());
            if has_wal {
                self.shard_queues
                    .entry(shard_id)
                    .or_default()
                    .push_back((req, target));
                self.try_flush_shard(shard_id, now);
                return;
            }
            if client_req_id != 0 {
                self.dedupe.insert_inflight(dkey);
                self.inflight_dedupe
                    .insert((target.from_lane, target.peer_key, target.request_id), dkey);
            }
            if let Some(shard_box) = self.shards.remove(&shard_id) {
                let chunk_id = self.next_chunk_id();
                let map = self.cached_map.clone();
                let fiber = spawn_admin_fiber(
                    shard_id,
                    shard_box,
                    req,
                    target,
                    chunk_id,
                    self.num_lanes,
                    self.merge_timeout_ms,
                    map,
                );
                self.start_fiber(shard_id, fiber, now);
            }
            return;
        }

        if self.shards.get(&shard_id).is_some_and(|s| s.frozen) {
            let expired = self
                .shards
                .get(&shard_id)
                .is_some_and(|s| s.merge_deadline_ms > 0 && now >= s.merge_deadline_ms);
            if expired {
                self.shard_queues
                    .entry(shard_id)
                    .or_default()
                    .push_back((req, target));
                if let Some(shard_box) = self.shards.remove(&shard_id) {
                    let map = self.cached_map.clone();
                    let fiber = spawn_auto_abort_merge_fiber(shard_id, shard_box, now, map);
                    self.start_fiber(shard_id, fiber, now);
                }
                return;
            }
            if matches!(
                req,
                FsRequest::Lookup { .. }
                    | FsRequest::Stat { .. }
                    | FsRequest::Readdir { .. }
                    | FsRequest::GetDirSettings { .. }
            ) {
                self.metrics.inc_reads();
            }
            self.send_reply(
                target,
                Reply::err(CODE_NOT_OWNER, "shard is frozen during merge"),
                now,
            );
            return;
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
            FsRequest::Lookup { parent, name, .. } => {
                self.metrics.inc_reads();
                let Some(shard) = self.shards.get_mut(&shard_id) else {
                    self.send_reply(target, Reply::err(CODE_NOT_OWNER, "shard unavailable"), now);
                    return;
                };
                if self.use_lsm && !shard.lsm_degraded && self.max_cached_inodes.is_some() {
                    if let Some(hit_entry) = shard.lookup_cached(parent, &name, now) {
                        self.metrics.inc_hot_cache_hits();
                        self.send_reply(
                            target,
                            Reply::ok(FsResponse::Lookup(Some(hit_entry)).to_capnp()),
                            now,
                        );
                    } else if let Some(shard_box) = self.shards.remove(&shard_id) {
                        let map = self.cached_map.clone();
                        let req = FsRequest::Lookup {
                            shard_id,
                            parent,
                            name,
                        };
                        let fiber =
                            spawn_cold_read_fiber(shard_id, shard_box, req, target, now, map);
                        self.start_fiber(shard_id, fiber, now);
                    }
                } else {
                    let hit = shard.hot_cache.get_dirent(parent, &name).is_some();
                    let entry = shard.lookup_cached(parent, &name, now);
                    if hit {
                        self.metrics.inc_hot_cache_hits();
                    } else {
                        self.metrics.inc_hot_cache_misses();
                    }
                    self.send_reply(target, Reply::ok(FsResponse::Lookup(entry).to_capnp()), now);
                }
            }
            FsRequest::Stat { inode, .. } => {
                self.metrics.inc_reads();
                let Some(shard) = self.shards.get_mut(&shard_id) else {
                    self.send_reply(target, Reply::err(CODE_NOT_OWNER, "shard unavailable"), now);
                    return;
                };
                if self.use_lsm && !shard.lsm_degraded && self.max_cached_inodes.is_some() {
                    if let Ok(ino) = shard.stat_cached(inode, now) {
                        self.metrics.inc_hot_cache_hits();
                        self.send_reply(target, Reply::ok(FsResponse::Stat(ino).to_capnp()), now);
                    } else if let Some(shard_box) = self.shards.remove(&shard_id) {
                        let map = self.cached_map.clone();
                        let fiber =
                            spawn_cold_read_fiber(shard_id, shard_box, req, target, now, map);
                        self.start_fiber(shard_id, fiber, now);
                    }
                } else {
                    let hit = shard.hot_cache.get_inode(inode).is_some();
                    let res = shard.stat_cached(inode, now);
                    if hit {
                        self.metrics.inc_hot_cache_hits();
                    } else {
                        self.metrics.inc_hot_cache_misses();
                    }
                    let reply = match res {
                        Ok(ino) => Reply::ok(FsResponse::Stat(ino).to_capnp()),
                        Err(e) => err_to_reply(e),
                    };
                    self.send_reply(target, reply, now);
                }
            }
            FsRequest::Readdir {
                dir, cursor, limit, ..
            } => {
                self.metrics.inc_reads();
                let Some(shard) = self.shards.get_mut(&shard_id) else {
                    self.send_reply(target, Reply::err(CODE_NOT_OWNER, "shard unavailable"), now);
                    return;
                };
                if self.use_lsm && !shard.lsm_degraded && self.max_cached_inodes.is_some() {
                    if let Some(shard_box) = self.shards.remove(&shard_id) {
                        let map = self.cached_map.clone();
                        let req = FsRequest::Readdir {
                            shard_id,
                            dir,
                            cursor,
                            limit,
                        };
                        let fiber =
                            spawn_cold_read_fiber(shard_id, shard_box, req, target, now, map);
                        self.start_fiber(shard_id, fiber, now);
                    }
                } else {
                    let reply =
                        match shard.readdir_page_with_store(dir, &cursor, limit, now, &NoopStore) {
                            Ok((entries, has_more, next_cursor)) => Reply::ok(
                                FsResponse::Readdir {
                                    entries,
                                    has_more,
                                    next_cursor,
                                }
                                .to_capnp(),
                            ),
                            Err(e) => err_to_reply(e),
                        };
                    self.send_reply(target, reply, now);
                }
            }
            FsRequest::GetDirSettings { dir, .. } => {
                self.metrics.inc_reads();
                let Some(shard) = self.shards.get_mut(&shard_id) else {
                    self.send_reply(target, Reply::err(CODE_NOT_OWNER, "shard unavailable"), now);
                    return;
                };
                if self.use_lsm
                    && !shard.lsm_degraded
                    && self.max_cached_inodes.is_some()
                    && !shard.has_inode_and_ancestors_cached(dir)
                {
                    if let Some(shard_box) = self.shards.remove(&shard_id) {
                        let map = self.cached_map.clone();
                        let req = FsRequest::GetDirSettings { shard_id, dir };
                        let fiber =
                            spawn_cold_read_fiber(shard_id, shard_box, req, target, now, map);
                        self.start_fiber(shard_id, fiber, now);
                    }
                    return;
                }
                let reply = match shard.get_dir_settings_cached(dir, now) {
                    Ok(s) => Reply::ok(FsResponse::GetDirSettings(s).to_capnp()),
                    Err(e) => err_to_reply(e),
                };
                self.send_reply(target, reply, now);
            }
            other => {
                let Some(shard) = self.shards.get_mut(&shard_id) else {
                    self.send_reply(target, Reply::err(CODE_NOT_OWNER, "shard unavailable"), now);
                    return;
                };
                if shard.next_batch.len() >= MAX_NEXT_BATCH {
                    self.metrics.inc_overloaded();
                    self.send_reply(
                        target,
                        Reply::err(CODE_OVERLOADED, "shard WAL batch queue full"),
                        now,
                    );
                    return;
                }
                if client_req_id != 0 {
                    self.dedupe.insert_inflight(dkey);
                    self.inflight_dedupe
                        .insert((target.from_lane, target.peer_key, target.request_id), dkey);
                }
                let mut_target = ReplyTarget {
                    client_req_id,
                    shard_id,
                    ..target
                };
                if self.use_lsm && !shard.lsm_degraded && self.max_cached_inodes.is_some() {
                    if let Some(shard_box) = self.shards.remove(&shard_id) {
                        let map = self.cached_map.clone();
                        let fiber = spawn_mutation_with_store_fiber(
                            shard_id, shard_box, other, mut_target, now, heat_dir, map,
                        );
                        self.start_fiber(shard_id, fiber, now);
                    }
                    return;
                }
                match shard.enqueue_mutation_with_store(other, mut_target, now, None) {
                    Ok(()) => {
                        self.metrics.inc_writes();
                        self.try_flush_shard(shard_id, now);
                        if let Some(dir) = heat_dir {
                            self.maybe_auto_split(shard_id, dir, now);
                        }
                    }
                    Err(e) => {
                        self.send_reply(mut_target, err_to_reply(e), now);
                    }
                }
            }
        }
    }

    pub fn run(&mut self, stop: &AtomicBool) {
        let mut busy_spins = 0u32;
        self.logger.info(
            now_ms().saturating_mul(1000),
            TAG_LIFECYCLE,
            self.lane_id as u64,
            0,
            self.id as i64,
            0,
            "lane reactor started",
        );

        while !stop.load(Ordering::Relaxed) {
            let now = now_ms();
            let mut did_work = false;

            self.ring.reap_and_park();
            self.wake.drain_cqes();

            self.events.clear();
            self.session.poll_into(now, &mut self.events);
            self.incoming.drain_into(&mut self.drain_buf);
            if !self.drain_buf.is_empty() {
                did_work = true;
                let mut reqs = std::mem::take(&mut self.drain_buf);
                for req in reqs.drain(..) {
                    self.handle_incoming(req, now);
                }
                self.drain_buf = reqs;
            }

            let mut fwd_buf = std::mem::take(&mut self.fwd_drain_buf);
            self.mesh.drain_with(|_src_lane, msg| fwd_buf.push(msg));
            if !fwd_buf.is_empty() {
                did_work = true;
                for msg in fwd_buf.drain(..) {
                    match msg {
                        ForwardedMsg::Request {
                            from_lane,
                            req,
                            peer_key,
                            request_id,
                        } => {
                            let shard_id = request_shard_id(&req);
                            self.dispatch_local_fs(
                                req,
                                ReplyTarget {
                                    from_lane: Some(from_lane),
                                    peer_key,
                                    request_id,
                                    client_req_id: 0,
                                    shard_id,
                                },
                                now,
                            );
                        }
                        ForwardedMsg::Reply {
                            peer_key,
                            request_id,
                            reply,
                        } => {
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
            self.fwd_drain_buf = fwd_buf;

            while let Some(evt) = self.ctrl_rx.try_recv() {
                did_work = true;
                self.handle_ctrl_event(evt, now);
            }

            self.cnode_completions.clear();
            self.cnode_async.poll_into(now, &mut self.cnode_completions);
            if !self.cnode_completions.is_empty() {
                did_work = true;
                let mut comps = std::mem::take(&mut self.cnode_completions);
                for comp in comps.drain(..) {
                    if let morze_cnode_client::sansio::CnodeOutcome::Map(ref map) = comp.outcome {
                        if self
                            .cached_map
                            .as_ref()
                            .is_none_or(|cur| map.map_epoch >= cur.map_epoch)
                        {
                            self.snode_async.update_map(map.clone());
                            self.cached_map = Some(Arc::new(map.clone()));
                        }
                    }
                    if let Some(shard_id) = self.cnode_op_to_shard.remove(&comp.op_id) {
                        if let Some(mut fiber) = self.fibers.remove(&shard_id) {
                            let status = fiber.resume(
                                crate::server::fibers::LfsFiberOutcome::Cnode(comp.outcome),
                            );
                            self.advance_fiber(shard_id, fiber, status, now);
                        }
                    }
                }
                self.cnode_completions = comps;
            }

            self.snode_completions.clear();
            self.snode_async.poll_into(now, &mut self.snode_completions);
            if !self.snode_completions.is_empty() {
                did_work = true;
                let mut comps = std::mem::take(&mut self.snode_completions);
                for comp in comps.drain(..) {
                    if let Some(shard_id) = self.snode_fiber_op_to_shard.remove(&comp.op_id) {
                        if let Some(mut fiber) = self.fibers.remove(&shard_id) {
                            let status = fiber.resume(
                                crate::server::fibers::LfsFiberOutcome::Snode(comp.outcome),
                            );
                            self.advance_fiber(shard_id, fiber, status, now);
                        }
                    } else {
                        self.handle_wal_completion(comp, now);
                    }
                }
                self.snode_completions = comps;
            }

            did_work |= self.drain_dirty_shards(now);
            did_work |= self.flush_fwd_out();
            did_work |= self.flush_ctrl_cmds();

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
            if self.last_metrics_flush.elapsed() >= METRICS_FLUSH_INTERVAL {
                self.metrics.flush();
                self.logger.flush_dropped();
                self.last_metrics_flush = Instant::now();
            }

            if did_work {
                busy_spins = 0;
            } else if busy_spins < 64 {
                busy_spins += 1;
                std::hint::spin_loop();
            } else {
                busy_spins = 0;
                self.wake.ensure_armed();
                self.wake.doorbell().set_sleeping(true);
                if self.has_pending_rings() {
                    self.wake.doorbell().set_sleeping(false);
                    continue;
                }
                let _ = self.ring.wait(1, IDLE_WAIT_TIMEOUT_US);
                self.wake.doorbell().set_sleeping(false);
            }
        }

        self.metrics.flush();
        self.logger.flush_dropped();
        self.push_ctrl_cmd(ControlCmd::ReleaseAll(self.lane_id), true);
        self.push_ctrl_cmd(ControlCmd::Shutdown, true);
        let _ = self.flush_ctrl_cmds();
    }
}

/// Placeholder store used when `readdir_page_with_store` runs in full-RAM mode
/// where `lsm` is disabled or degraded.
struct NoopStore;

impl crate::traits::ShardStore for NoopStore {
    fn put_chunk(
        &self,
        _pool_id: cnode::PoolId,
        _chunk_id: cnode::ChunkId,
        _data: &[u8],
    ) -> Result<(), crate::traits::StoreError> {
        Err(crate::traits::StoreError::Io("noop store".into()))
    }
    fn append_chunk(
        &self,
        _pool_id: cnode::PoolId,
        _chunk_id: cnode::ChunkId,
        _offset: u64,
        _data: &[u8],
    ) -> Result<u64, crate::traits::StoreError> {
        Err(crate::traits::StoreError::Io("noop store".into()))
    }
    fn get_chunk(
        &self,
        _pool_id: cnode::PoolId,
        _chunk_id: cnode::ChunkId,
    ) -> Result<Vec<u8>, crate::traits::StoreError> {
        Err(crate::traits::StoreError::Io("noop store".into()))
    }
    fn get_range(
        &self,
        _pool_id: cnode::PoolId,
        _chunk_id: cnode::ChunkId,
        _offset: u64,
        _len: usize,
    ) -> Result<Vec<u8>, crate::traits::StoreError> {
        Err(crate::traits::StoreError::Io("noop store".into()))
    }
    fn delete_chunk(
        &self,
        _pool_id: cnode::PoolId,
        _chunk_id: cnode::ChunkId,
    ) -> Result<(), crate::traits::StoreError> {
        Err(crate::traits::StoreError::Io("noop store".into()))
    }
    fn seal_chunk(
        &self,
        _pool_id: cnode::PoolId,
        _chunk_id: cnode::ChunkId,
    ) -> Result<u64, crate::traits::StoreError> {
        Err(crate::traits::StoreError::Io("noop store".into()))
    }
    fn chunk_len(
        &self,
        _pool_id: cnode::PoolId,
        _chunk_id: cnode::ChunkId,
    ) -> Result<u64, crate::traits::StoreError> {
        Err(crate::traits::StoreError::Io("noop store".into()))
    }
    fn list_chunks(
        &self,
        _pool_id: cnode::PoolId,
    ) -> Result<Vec<cnode::ChunkId>, crate::traits::StoreError> {
        Err(crate::traits::StoreError::Io("noop store".into()))
    }
}
