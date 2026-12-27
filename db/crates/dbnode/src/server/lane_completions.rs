//! Control ring and background offload completion handlers for [`LaneReactor`].

use morze_logging::{LogFields, TAG_SYSTEM};
use morzedb_proto::{ErrorCode, RpcResponse};

use crate::lane::shard::DedupeOutcome;
use crate::lane::{BgOffloadReq, BgOffloadResp, LaneControl, CTR_SPLITS};

use super::bg_maintenance::ServerBgResp;
use super::lane_coord::{make_err_payload, LaneMsg, PendingBgOp, WaitingOpen, WalDoneAction};
use super::lane_loop::{panic_payload_msg, LaneReactor};

impl LaneReactor {
    pub(super) fn handle_lane_control(&mut self, ctrl: LaneControl, now: u64) {
        let outbox_err_ctx = match &ctrl {
            LaneControl::ApplyOutbox {
                req_id,
                target_shard_id,
                ..
            } => Some((*req_id, *target_shard_id)),
            _ => None,
        };
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.handle_lane_control_inner(ctrl, now);
        }));
        if let Err(payload) = res {
            let msg = panic_payload_msg(payload);
            let shard_id = outbox_err_ctx.map(|(_, sid)| sid).unwrap_or(0);
            self.record_lane_panic(shard_id, &msg, now);
            if let Some((req_id, _)) = outbox_err_ctx {
                self.push_offload(BgOffloadReq::OutboxApplyAck {
                    req_id,
                    result: Err(format!("internal error during outbox apply: {msg}")),
                });
            }
        }
    }

    fn handle_lane_control_inner(&mut self, ctrl: LaneControl, now: u64) {
        match ctrl {
            LaneControl::ReloadManifest { shard_id, reload }
            | LaneControl::ReloadShardManifest { shard_id, reload } => {
                let _ = self.lane.set_pending_reload(shard_id, reload, now);
            }
            LaneControl::EvictShard { shard_id } => {
                if let Some(shard) = self.lane.shards.get_mut(shard_id) {
                    if shard.is_busy() {
                        shard.pending_evict = true;
                    } else {
                        self.lane.evict_poisoned_shard(shard_id, now);
                    }
                }
            }
            LaneControl::ApplyOutbox {
                req_id,
                target_shard_id,
                source_shard_id,
                entries,
            } => {
                if self.lane.require_valid_host_lease(now).is_err() {
                    self.push_offload(BgOffloadReq::OutboxApplyAck {
                        req_id,
                        result: Err("host lease lost".to_string()),
                    });
                    return;
                }
                if self.needs_offlane_open(target_shard_id) {
                    self.enqueue_shard_open(
                        target_shard_id,
                        WaitingOpen::Outbox {
                            req_id,
                            target_shard_id,
                            source_shard_id,
                            entries,
                        },
                    );
                    return;
                }
                if self
                    .lane
                    .shards
                    .get(target_shard_id)
                    .is_some_and(|s| s.pending_wal_commit || s.active_query_readers > 0)
                {
                    self.push_offload(BgOffloadReq::OutboxApplyAck {
                        req_id,
                        result: Err("shard busy".to_string()),
                    });
                    return;
                }
                let resp = self.lane.handle_outbox_apply(
                    target_shard_id,
                    source_shard_id,
                    &entries,
                    now,
                );
                match resp {
                    RpcResponse::OutboxApply {
                        applied_count,
                        last_seq,
                    } => {
                        self.finalize_with_wal_barrier(
                            target_shard_id,
                            WalDoneAction::OutboxAck {
                                req_id,
                                applied_count,
                                last_seq,
                            },
                            now,
                        );
                    }
                    RpcResponse::Error(err) => {
                        self.push_offload(BgOffloadReq::OutboxApplyAck {
                            req_id,
                            result: Err(format!("{:?}: {}", err.code, err.message)),
                        });
                    }
                    other => {
                        self.push_offload(BgOffloadReq::OutboxApplyAck {
                            req_id,
                            result: Err(format!("unexpected outbox response: {other:?}")),
                        });
                    }
                }
            }
            LaneControl::SetOutboxPending { shard_id, count } => {
                if let Some(shard) = self.lane.shards.get_mut(shard_id) {
                    shard.set_outbox_pending_count(count);
                }
            }
            LaneControl::AdvanceDdlSeq { group_id, ddl_seq } => {
                for sid in self.lane.shards.shard_ids() {
                    if let Some(shard) = self.lane.shards.get_mut(sid) {
                        if shard.group_id == group_id {
                            shard.catalog.last_applied_ddl_seq =
                                shard.catalog.last_applied_ddl_seq.max(ddl_seq);
                        }
                    }
                }
            }
            LaneControl::Drain => {
                let _ = self.lane.reap_expired_txs(now);
            }
            LaneControl::Shutdown => {}
        }
    }

    pub(super) fn handle_offload_resp(&mut self, envelope: ServerBgResp, now: u64) {
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.handle_offload_resp_inner(envelope, now);
        }));
        if let Err(payload) = res {
            let msg = panic_payload_msg(payload);
            self.record_lane_panic(0, &msg, now);
        }
    }

    fn handle_offload_resp_inner(&mut self, envelope: ServerBgResp, now: u64) {
        let resp = match envelope {
            ServerBgResp::Offload(r) => r,
            ServerBgResp::SplitFailed {
                req_id,
                message,
                committed_flush,
            } => {
                if let Some(PendingBgOp::Split {
                    dest,
                    parent_shard_id,
                    ..
                }) = self.pending_bg.remove(&req_id)
                {
                    if let Some(cf) = committed_flush {
                        self.lane.apply_completed_flush(
                            cf.shard_id,
                            cf.pointer,
                            &cf.flushed_ssts,
                            &cf.tombstone_ssts,
                            cf.bytes_written,
                            &cf.cleared_prefixes,
                            &cf.dropped_cfs_snapshot,
                            &cf.uncommitted_ssts_snapshot,
                        );
                    } else {
                        self.lane.abort_flush_in_flight(parent_shard_id);
                    }
                    if let Some(parent) = self.lane.shards.get_mut(parent_shard_id) {
                        parent.splitting = false;
                    }
                    let _ = self.lane.maybe_complete_pending_evict(parent_shard_id, now);
                    self.send_response(
                        dest,
                        self.err_resp(ErrorCode::InvalidArgument, message),
                        now,
                    );
                }
                return;
            }
        };
        let req_id = match &resp {
            BgOffloadResp::Ok { req_id }
            | BgOffloadResp::ShardOpened { req_id, .. }
            | BgOffloadResp::Flushed { req_id, .. }
            | BgOffloadResp::Compacted { req_id, .. }
            | BgOffloadResp::ShardSplit { req_id, .. }
            | BgOffloadResp::DdlPersisted { req_id, .. }
            | BgOffloadResp::Err { req_id, .. } => *req_id,
        };
        let Some(op) = self.pending_bg.remove(&req_id) else {
            return;
        };
        match (op, resp) {
            (PendingBgOp::OpenShard { shard_id }, BgOffloadResp::ShardOpened { data, .. }) => {
                self.refresh_routes();
                self.open_in_flight.remove(&shard_id);
                let res = match self.lane.routes.get_shard(shard_id) {
                    Some(rec) => self.lane.install_opened_shard_data(&rec, *data, now),
                    None => Err(format!("shard {shard_id} disappeared from ShardZero")),
                };
                let waiters = self.waiting_open.remove(&shard_id).unwrap_or_default();
                match res {
                    Ok(()) => {
                        for w in waiters {
                            match w {
                                WaitingOpen::Rpc {
                                    peer_key,
                                    req,
                                    dest,
                                    deadline_ms,
                                } => {
                                    self.dispatch_local_shard_req(
                                        shard_id,
                                        peer_key,
                                        req,
                                        dest,
                                        deadline_ms,
                                        now,
                                    );
                                }
                                WaitingOpen::Outbox {
                                    req_id,
                                    target_shard_id,
                                    source_shard_id,
                                    entries,
                                } => {
                                    self.handle_lane_control(
                                        LaneControl::ApplyOutbox {
                                            req_id,
                                            target_shard_id,
                                            source_shard_id,
                                            entries,
                                        },
                                        now,
                                    );
                                }
                                WaitingOpen::PrepareDdl {
                                    from_lane,
                                    coord_id,
                                    client_instance_id,
                                    request_id,
                                    group_name,
                                    ddl_sql,
                                } => {
                                    self.handle_local_prepare_ddl(
                                        from_lane,
                                        coord_id,
                                        client_instance_id,
                                        request_id,
                                        group_name,
                                        ddl_sql,
                                        now,
                                    );
                                }
                            }
                        }
                    }
                    Err(msg) => {
                        self.fail_open_waiters(waiters, msg, now);
                    }
                }
            }
            (PendingBgOp::OpenShard { shard_id }, BgOffloadResp::Err { message, .. }) => {
                self.open_in_flight.remove(&shard_id);
                let waiters = self.waiting_open.remove(&shard_id).unwrap_or_default();
                self.fail_open_waiters(waiters, message, now);
            }
            (
                PendingBgOp::Split {
                    dest,
                    parent_shard_id,
                    client_instance_id,
                    request_id,
                },
                BgOffloadResp::ShardSplit {
                    left_shard_id,
                    right_shard_id,
                    route_epoch,
                    ..
                },
            ) => {
                self.refresh_routes();
                self.lane.shards.remove(parent_shard_id);
                self.lane.wal_sinks.remove(&parent_shard_id);
                self.lane.split_dedupe.insert(
                    client_instance_id,
                    request_id,
                    DedupeOutcome::Split {
                        left_shard_id,
                        right_shard_id,
                        route_epoch,
                    },
                );
                if let Some(m) = self.lane.metrics.as_mut() {
                    m.inc_counter_id(CTR_SPLITS);
                }
                self.send_response(
                    dest,
                    RpcResponse::Split {
                        left_shard_id,
                        right_shard_id,
                        route_epoch,
                    },
                    now,
                );
            }
            (
                PendingBgOp::Split {
                    dest,
                    parent_shard_id,
                    ..
                },
                BgOffloadResp::Err { message, .. },
            ) => {
                self.lane.abort_flush_in_flight(parent_shard_id);
                if let Some(parent) = self.lane.shards.get_mut(parent_shard_id) {
                    parent.splitting = false;
                }
                let _ = self.lane.maybe_complete_pending_evict(parent_shard_id, now);
                self.send_response(dest, self.err_resp(ErrorCode::InvalidArgument, message), now);
            }
            (
                PendingBgOp::CompactFlush {
                    dest,
                    shard_id,
                    cf_id,
                    force_rewrite_clamped,
                    major,
                    dropped_cfs_snapshot,
                    uncommitted_ssts_snapshot,
                },
                BgOffloadResp::Flushed {
                    pointer,
                    bytes_written,
                    flushed_ssts,
                    tombstone_ssts,
                    lsm_manifest,
                    catalog_bytes,
                    cleared_prefixes,
                    ..
                },
            ) => {
                self.lane.apply_completed_flush(
                    shard_id,
                    pointer,
                    &flushed_ssts,
                    &tombstone_ssts,
                    bytes_written,
                    &cleared_prefixes,
                    &dropped_cfs_snapshot,
                    &uncommitted_ssts_snapshot,
                );
                let cid = self.alloc_id();
                if !self.push_offload(BgOffloadReq::CompactShard {
                    req_id: cid,
                    shard_id,
                    cf_id,
                    force_rewrite_clamped,
                    major,
                    prev_ptr: pointer,
                    base_manifest: lsm_manifest,
                    catalog_bytes,
                }) {
                    if let Some(shard) = self.lane.shards.get_mut(shard_id) {
                        shard.compact_in_flight = false;
                    }
                    let _ = self.lane.maybe_complete_pending_evict(shard_id, now);
                    self.send_response(
                        dest,
                        self.err_resp(ErrorCode::Overloaded, "offload queue full".to_string()),
                        now,
                    );
                    return;
                }
                self.pending_bg
                    .insert(cid, PendingBgOp::CompactRun { dest, shard_id });
            }
            (
                PendingBgOp::CompactRun { dest, shard_id },
                BgOffloadResp::Compacted {
                    files_compacted,
                    bytes_rewritten,
                    reload,
                    ..
                },
            ) => {
                if let Some(shard) = self.lane.shards.get_mut(shard_id) {
                    shard.compact_in_flight = false;
                }
                if let Some(r) = reload {
                    let _ = self.lane.set_pending_reload(shard_id, r, now);
                }
                let _ = self.lane.maybe_complete_pending_evict(shard_id, now);
                self.send_response(
                    dest,
                    RpcResponse::Compact {
                        files_compacted,
                        bytes_rewritten,
                    },
                    now,
                );
            }
            (
                PendingBgOp::CompactFlush { dest, shard_id, .. },
                BgOffloadResp::Err { message, .. },
            ) => {
                self.lane.abort_flush_in_flight(shard_id);
                if let Some(shard) = self.lane.shards.get_mut(shard_id) {
                    shard.compact_in_flight = false;
                }
                let _ = self.lane.maybe_complete_pending_evict(shard_id, now);
                self.send_response(dest, self.err_resp(ErrorCode::IoError, message), now);
            }
            (
                PendingBgOp::CompactRun { dest, shard_id },
                BgOffloadResp::Err { message, .. },
            ) => {
                if let Some(shard) = self.lane.shards.get_mut(shard_id) {
                    shard.compact_in_flight = false;
                }
                let _ = self.lane.maybe_complete_pending_evict(shard_id, now);
                self.send_response(dest, self.err_resp(ErrorCode::IoError, message), now);
            }
            (
                PendingBgOp::DrainFlush {
                    from_lane,
                    coord_id,
                    shard_id,
                    dropped_cfs_snapshot,
                    uncommitted_ssts_snapshot,
                },
                BgOffloadResp::Flushed {
                    pointer,
                    bytes_written,
                    flushed_ssts,
                    tombstone_ssts,
                    cleared_prefixes,
                    ..
                },
            ) => {
                self.lane.apply_completed_flush(
                    shard_id,
                    pointer,
                    &flushed_ssts,
                    &tombstone_ssts,
                    bytes_written,
                    &cleared_prefixes,
                    &dropped_cfs_snapshot,
                    &uncommitted_ssts_snapshot,
                );
                self.on_drain_flush_done(from_lane, coord_id, true, now);
            }
            (
                PendingBgOp::DrainFlush {
                    from_lane,
                    coord_id,
                    shard_id,
                ..
                },
                BgOffloadResp::Err { message, .. },
            ) => {
                self.lane.abort_flush_in_flight(shard_id);
                if let Some(log) = self.lane.logger.as_mut() {
                    log.warn_fields(
                        now.saturating_mul(1000),
                        TAG_SYSTEM,
                        LogFields::new().shard_id(shard_id).msg(&message),
                    );
                }
                self.on_drain_flush_done(from_lane, coord_id, false, now);
            }
            (
                PendingBgOp::AutoFlush {
                    shard_id,
                    dropped_cfs_snapshot,
                    uncommitted_ssts_snapshot,
                },
                BgOffloadResp::Flushed {
                    pointer,
                    bytes_written,
                    flushed_ssts,
                    tombstone_ssts,
                    cleared_prefixes,
                    ..
                },
            ) => {
                self.lane.apply_completed_flush(
                    shard_id,
                    pointer,
                    &flushed_ssts,
                    &tombstone_ssts,
                    bytes_written,
                    &cleared_prefixes,
                    &dropped_cfs_snapshot,
                    &uncommitted_ssts_snapshot,
                );
                self.maybe_trigger_auto_compaction(shard_id, now);
            }
            (
                PendingBgOp::AutoCompact { shard_id },
                BgOffloadResp::Compacted {
                    files_compacted: _,
                    reload,
                    ..
                },
            ) => {
                if let Some(shard) = self.lane.shards.get_mut(shard_id) {
                    shard.compact_in_flight = false;
                }
                if let Some(r) = reload {
                    let _ = self.lane.set_pending_reload(shard_id, r, now);
                }
                let _ = self.lane.maybe_complete_pending_evict(shard_id, now);
            }
            (
                PendingBgOp::AutoCompact { shard_id },
                BgOffloadResp::Err { message, .. },
            ) => {
                if let Some(shard) = self.lane.shards.get_mut(shard_id) {
                    shard.compact_in_flight = false;
                }
                let _ = self.lane.maybe_complete_pending_evict(shard_id, now);
                if let Some(log) = self.lane.logger.as_mut() {
                    log.warn_fields(
                        now.saturating_mul(1000),
                        TAG_SYSTEM,
                        LogFields::new().shard_id(shard_id).msg(&message),
                    );
                }
            }
            (
                PendingBgOp::AutoFlush { shard_id, .. },
                BgOffloadResp::Err { message, .. },
            ) => {
                self.lane.abort_flush_in_flight(shard_id);
                if let Some(log) = self.lane.logger.as_mut() {
                    log.warn_fields(
                        now.saturating_mul(1000),
                        TAG_SYSTEM,
                        LogFields::new().shard_id(shard_id).msg(&message),
                    );
                }
            }
            (
                PendingBgOp::PersistDdlGroup {
                    dest,
                    client_instance_id,
                    request_id,
                    group_name,
                    schema_version,
                },
                BgOffloadResp::DdlPersisted { ddl_seq, .. },
            ) => {
                self.refresh_routes();
                if let Err(err) = self.lane.require_valid_host_lease(now) {
                    self.send_response(dest, RpcResponse::Error(err), now);
                    return;
                }
                let sids = self
                    .lane
                    .active_group_shards_on_lane(&group_name, self.lane.lane_idx);
                for sid in sids {
                    if let Some(shard) = self.lane.shards.get_mut(sid) {
                        shard.catalog.last_applied_ddl_seq =
                            shard.catalog.last_applied_ddl_seq.max(ddl_seq);
                    }
                }
                self.lane
                    .record_ddl_dedupe(client_instance_id, request_id, schema_version);
                self.send_response(dest, RpcResponse::Ddl { schema_version }, now);
            }
            (
                PendingBgOp::PersistDdlGroup {
                    dest, group_name, ..
                },
                BgOffloadResp::Err { message, .. },
            ) => {
                self.send_response(
                    dest,
                    self.err_resp(
                        ErrorCode::IoError,
                        format!("failed to persist ShardZero for group '{group_name}': {message}"),
                    ),
                    now,
                );
            }
            _ => {}
        }
    }

    fn on_drain_flush_done(&mut self, from_lane: usize, coord_id: u64, ok: bool, now: u64) {
        let key = (from_lane, coord_id);
        let done = if let Some(st) = self.local_drains.get_mut(&key) {
            st.awaiting_flushes = st.awaiting_flushes.saturating_sub(1);
            if ok {
                st.drained_shards = st.drained_shards.saturating_add(1);
            } else {
                st.ok = false;
            }
            st.awaiting_flushes == 0
        } else {
            false
        };
        if done {
            if let Some(st) = self.local_drains.remove(&key) {
                self.finish_local_drain(st.from_lane, st.coord_id, st.drained_shards, st.ok, now);
            }
        }
    }

    pub(super) fn fail_open_waiters(&mut self, waiters: Vec<WaitingOpen>, msg: String, now: u64) {
        for w in waiters {
            match w {
                WaitingOpen::Rpc { dest, .. } => {
                    self.send_response(dest, self.err_resp(ErrorCode::IoError, msg.clone()), now);
                }
                WaitingOpen::Outbox { req_id, .. } => {
                    self.push_offload(BgOffloadReq::OutboxApplyAck {
                        req_id,
                        result: Err(msg.clone()),
                    });
                }
                WaitingOpen::PrepareDdl {
                    from_lane,
                    coord_id,
                    ..
                } => {
                    let err = make_err_payload(
                        ErrorCode::IoError,
                        msg.clone(),
                        self.lane.routes.latest_route_epoch(),
                        self.lane.node_id,
                        self.lane.owner_addr.clone(),
                    );
                    if from_lane == self.lane.lane_idx {
                        self.on_prepare_ddl_resp(coord_id, self.lane.lane_idx, Err(err), now);
                    } else {
                        self.send_mesh_or_warn(
                            from_lane,
                            LaneMsg::PrepareDdlResp {
                                coord_id,
                                lane_idx: self.lane.lane_idx,
                                result: Err(err),
                            },
                            now,
                            "dropped PrepareDdlResp on full mesh queue",
                        );
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;
    use std::time::Instant;

    use laneio::{ArmedDoorbell, Ring};
    use morze_metrics::MetricsRegistry;
    use reactor::{lane_broadcast, lane_mesh, wake_channel, WakeDoorbell};
    use shinkansen::bearer::BatchIoUring;
    use shinkansen::client::Session;
    use shinkansen::transport::Budget;

    use crate::config::DbnodeConfig;
    use crate::lane::{BgJob, BgOffloadReq, LaneAuth, LaneControl, LaneState};
    use crate::leases::LeaseStatus;
    use crate::meta::ShardZero;
    use crate::server::doorbell::IncomingQueue;
    use crate::server::lane_loop::{LaneReactor, WAKE_CANCEL_USER_DATA, WAKE_USER_DATA};
    use crate::server::{METRIC_COUNTERS, METRIC_GAUGES, METRIC_HISTOGRAMS};
    use crate::InMemoryFsBackend;

    #[test]
    fn apply_outbox_rejected_when_host_lease_lost() {
        let mut cfg = DbnodeConfig::for_test();
        cfg.bind_addr = "127.0.0.1:0".parse().unwrap();
        cfg.tenant_id = "t1".to_string();
        let ring = Arc::new(Ring::new(16, 64).expect("ring"));
        let doorbell = Arc::new(WakeDoorbell::new().expect("doorbell"));
        let bearer = BatchIoUring::bind_on_ring_reuseport(
            cfg.bind_addr,
            64 * 1024,
            Arc::clone(&ring),
            None,
        )
        .expect("bearer");
        cfg.bind_addr = bearer.local_addr();
        let session = Session::server(bearer, Budget::new(64, 1500));
        let incoming = Arc::new(IncomingQueue::new());
        let mut mesh_handles = lane_mesh(1, 16, 16, std::slice::from_ref(&doorbell));
        let mesh = mesh_handles.pop().expect("mesh");
        let (bg_tx, _bg_rx) = wake_channel::<BgJob>(16, 16, Arc::clone(&doorbell));
        let (offload_tx, mut offload_rx) =
            wake_channel::<BgOffloadReq>(16, 16, Arc::clone(&doorbell));
        let (_offload_resp_tx, offload_resp_rx) = wake_channel(16, 16, Arc::clone(&doorbell));
        let (_ctrl_tx, ctrl_rx) = wake_channel::<LaneControl>(16, 16, Arc::clone(&doorbell));
        let initial_routes = ShardZero::new("t1").route_snapshot();
        let (_routes_tx, mut routes_rxs) =
            lane_broadcast(1, Arc::clone(&initial_routes), Some(std::slice::from_ref(&doorbell)));
        let routes_rx = routes_rxs.pop().expect("routes_rx");
        let host_lease = Arc::new(LeaseStatus::new(1, 500, false));
        let backend: Arc<dyn crate::DbFsBackend> = Arc::new(InMemoryFsBackend::new());
        let lane = LaneState::new_for_server(
            0,
            1,
            cfg,
            LaneAuth::allow_all_for_dev("t1"),
            Arc::clone(&initial_routes),
            Some(backend),
            host_lease,
            bg_tx,
            1_000,
        );
        let metrics = Arc::new(MetricsRegistry::new(
            "dbnode_test",
            METRIC_COUNTERS,
            METRIC_GAUGES,
            METRIC_HISTOGRAMS,
            1,
        ));
        let wake = ArmedDoorbell::new(
            doorbell,
            Arc::clone(&ring),
            WAKE_USER_DATA,
            WAKE_CANCEL_USER_DATA,
        );
        let mut reactor = LaneReactor {
            lane,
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
            offload_rx: offload_resp_rx,
            ctrl_rx,
            metrics_writer: metrics.lane_writer(0),
            next_id: 1,
            pending_fwd: HashMap::new(),
            pending_bg: HashMap::new(),
            open_in_flight: HashSet::new(),
            waiting_open: HashMap::new(),
            ddl_coords: HashMap::new(),
            drain_coords: HashMap::new(),
            local_drains: HashMap::new(),
            pending_wal_commits: HashMap::new(),
            wal_op_to_commit: HashMap::new(),
            pending_ddl_wals: HashMap::new(),
            wal_frames_scratch: Vec::new(),
            wal_done_scratch: Vec::new(),
            query_fibers: Vec::new(),
            dml_fibers: Vec::new(),
            evicted_peers_scratch: Vec::new(),
            last_metrics_flush: Instant::now(),
            last_reap_ms: 1_000,
        };

        reactor.handle_lane_control(
            LaneControl::ApplyOutbox {
                req_id: 42,
                target_shard_id: 1,
                source_shard_id: 2,
                entries: Vec::new(),
            },
            1_000,
        );
        reactor.offload_tx.flush();
        match offload_rx.try_recv() {
            Some(BgOffloadReq::OutboxApplyAck { req_id, result }) => {
                assert_eq!(req_id, 42);
                assert_eq!(result, Err("host lease lost".to_string()));
            }
            other => panic!("expected OutboxApplyAck Err(host lease lost), got {other:?}"),
        }
    }

    #[test]
    fn evict_shard_defers_while_busy_and_completes_when_idle() {
        use crate::server::lane_coord::{LaneMsg, ReplyDest};
        use morzedb_proto::{ErrorCode, RpcRequest, RpcResponse};

        let mut cfg = DbnodeConfig::for_test();
        cfg.bind_addr = "127.0.0.1:0".parse().unwrap();
        cfg.tenant_id = "t1".to_string();
        cfg.node_id = 1;
        let ring = Arc::new(Ring::new(16, 64).expect("ring"));
        let doorbell = Arc::new(WakeDoorbell::new().expect("doorbell"));
        let bearer = BatchIoUring::bind_on_ring_reuseport(
            cfg.bind_addr,
            64 * 1024,
            Arc::clone(&ring),
            None,
        )
        .expect("bearer");
        cfg.bind_addr = bearer.local_addr();
        let session = Session::server(bearer, Budget::new(64, 1500));
        let incoming = Arc::new(IncomingQueue::new());
        let doorbell2 = Arc::new(WakeDoorbell::new().expect("doorbell2"));
        let doorbells = [Arc::clone(&doorbell), Arc::clone(&doorbell2)];
        let mut mesh_handles = lane_mesh(2, 16, 16, &doorbells);
        let mut peer_mesh = mesh_handles.pop().expect("peer_mesh");
        let mesh = mesh_handles.pop().expect("mesh");
        let (bg_tx, _bg_rx) = wake_channel::<BgJob>(16, 16, Arc::clone(&doorbell));
        let (offload_tx, _offload_rx) =
            wake_channel::<BgOffloadReq>(16, 16, Arc::clone(&doorbell));
        let (_offload_resp_tx, offload_resp_rx) = wake_channel(16, 16, Arc::clone(&doorbell));
        let (_ctrl_tx, ctrl_rx) = wake_channel::<LaneControl>(16, 16, Arc::clone(&doorbell));
        let mut s0 = ShardZero::new("t1");
        let grp = s0
            .register_table_group(
                "grp",
                "range",
                "CREATE TABLE t (id INT PRIMARY KEY)",
                1_000,
            )
            .expect("register group");
        s0.create_shard(1, grp.group_id, Vec::new(), Vec::new(), 1, cfg.bind_addr.to_string(), 0, 1)
            .expect("create shard");
        let initial_routes = s0.route_snapshot();
        let (_routes_tx, mut routes_rxs) =
            lane_broadcast(1, Arc::clone(&initial_routes), Some(std::slice::from_ref(&doorbell)));
        let routes_rx = routes_rxs.pop().expect("routes_rx");
        let host_lease = Arc::new(LeaseStatus::new(1, 60_000, true));
        let backend: Arc<dyn crate::DbFsBackend> = Arc::new(InMemoryFsBackend::new());
        s0.save_snapshot_durable(backend.as_ref(), None)
            .expect("save shard zero");
        let storage = Arc::new(reactor::LaneCell::new(crate::LfsShardStorage::new(
            cfg.tenant_id.clone(),
            Arc::clone(&backend),
            cfg.lsm.clone(),
            cfg.max_wal_seg_bytes,
            cfg.max_wal_seg_extents,
        )));
        let shard0 = Arc::new(reactor::LaneCell::new(s0));
        let mut lane = LaneState::new(
            0,
            1,
            cfg.clone(),
            LaneAuth::allow_all_for_dev("t1"),
            storage,
            shard0,
            backend,
            host_lease,
            bg_tx,
            1_000,
        );
        let rec = initial_routes.get_shard(1).expect("shard 1 record").clone();
        let mut shard = lane.open_shard_from_storage(&rec).expect("open shard 1");
        shard.active_query_readers = 1;
        lane.shards.insert(shard);

        let metrics = Arc::new(MetricsRegistry::new(
            "dbnode_test",
            METRIC_COUNTERS,
            METRIC_GAUGES,
            METRIC_HISTOGRAMS,
            1,
        ));
        let wake = ArmedDoorbell::new(
            doorbell,
            Arc::clone(&ring),
            WAKE_USER_DATA,
            WAKE_CANCEL_USER_DATA,
        );
        let mut reactor = LaneReactor {
            lane,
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
            offload_rx: offload_resp_rx,
            ctrl_rx,
            metrics_writer: metrics.lane_writer(0),
            next_id: 1,
            pending_fwd: HashMap::new(),
            pending_bg: HashMap::new(),
            open_in_flight: HashSet::new(),
            waiting_open: HashMap::new(),
            ddl_coords: HashMap::new(),
            drain_coords: HashMap::new(),
            local_drains: HashMap::new(),
            pending_wal_commits: HashMap::new(),
            wal_op_to_commit: HashMap::new(),
            pending_ddl_wals: HashMap::new(),
            wal_frames_scratch: Vec::new(),
            wal_done_scratch: Vec::new(),
            query_fibers: Vec::new(),
            dml_fibers: Vec::new(),
            evicted_peers_scratch: Vec::new(),
            last_metrics_flush: Instant::now(),
            last_reap_ms: 1_000,
        };

        // EvictShard while busy defers eviction and sets pending_evict.
        reactor.handle_lane_control(LaneControl::EvictShard { shard_id: 1 }, 1_000);
        assert!(reactor.lane.shards.contains(1));
        assert!(reactor.lane.shards.get(1).expect("shard").pending_evict);

        // Once the active query reader completes, eviction completes automatically.
        reactor.dec_query_reader(1, 1_000);
        assert!(!reactor.lane.shards.contains(1));

        // Async query after route reassignment returns NotOwner.
        let mut s0_reassigned = ShardZero::new("t1");
        let grp2 = s0_reassigned
            .register_table_group(
                "grp",
                "range",
                "CREATE TABLE t (id INT PRIMARY KEY)",
                1_000,
            )
            .expect("register group");
        s0_reassigned
            .create_shard(1, grp2.group_id, Vec::new(), Vec::new(), 99, "10.0.0.99:9400".to_string(), 0, 5)
            .expect("create shard");
        reactor.lane.routes = s0_reassigned.route_snapshot();
        reactor.dispatch_local_shard_req(
            1,
            0,
            RpcRequest::Query {
                shard_id: 1,
                route_epoch: 0,
                sql: "SELECT 1".to_string(),
                params: Vec::new(),
                limit: 10,
                cursor: Vec::new(),
            },
            ReplyDest::Mesh {
                from_lane: 1,
                corr_id: 7,
            },
            0,
            1_000,
        );
        let mut msgs = Vec::new();
        peer_mesh.drain_into(&mut msgs);
        assert_eq!(msgs.len(), 1);
        match &msgs[0] {
            LaneMsg::ForwardResp { corr_id: 7, resp: RpcResponse::Error(err) } => {
                assert_eq!(err.code, ErrorCode::NotOwner);
                assert_eq!(err.owner_node_id, 99);
            }
            other => panic!("expected NotOwner reply for reassigned shard query, got {other:?}"),
        }
    }
}
