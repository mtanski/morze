//! Multi-lane DDL (prepare/commit/abort) and cluster-wide `Drain` coordination
//! for [`LaneReactor`].

use morzedb_proto::{ErrorCode, RpcErrorPayload, RpcResponse};

use crate::lane::shard::DedupeOutcome;
use crate::lane::{parse_create_table_group_ddl, BgOffloadReq, CTR_DEDUPE_HITS};

use super::lane_coord::{
    make_err_payload, DdlCoordState, DdlPhase, DrainCoordState, LaneMsg, LocalDrainState,
    PendingBgOp, PendingDdlWal, ReplyDest, WaitingOpen, WalDoneAction,
};
use super::lane_loop::{panic_payload_msg, LaneReactor};

impl LaneReactor {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn start_ddl_coord(
        &mut self,
        dest: ReplyDest,
        group_name: String,
        ddl_sql: String,
        client_instance_id: u64,
        request_id: u64,
        deadline_ms: u64,
        now: u64,
    ) {
        if let Err(err) = self.lane.require_valid_host_lease(now) {
            self.send_response(dest, RpcResponse::Error(err), now);
            return;
        }
        if let Some(DedupeOutcome::Ddl { schema_version }) =
            self.lane.ddl_dedupe.get(client_instance_id, request_id)
        {
            if let Some(m) = self.lane.metrics.as_mut() {
                m.inc_counter_id(CTR_DEDUPE_HITS);
            }
            self.send_response(
                dest,
                RpcResponse::Ddl {
                    schema_version: *schema_version,
                },
                now,
            );
            return;
        }
        let pending_create_group = parse_create_table_group_ddl(&ddl_sql)
            .filter(|(gname, _, _)| self.lane.routes.get_table_group_by_name(gname).is_none());
        if self.lane.has_remote_active_shards(&group_name) {
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::NotOwner,
                    format!(
                        "table group '{group_name}' has active shards on remote nodes; refusing partial local DDL"
                    ),
                ),
                now,
            );
            return;
        }
        let target_lanes = self.lane.active_group_lanes(&group_name);
        if target_lanes.is_empty() {
            self.send_response(
                dest,
                self.err_resp(
                    ErrorCode::InvalidArgument,
                    format!("table group '{group_name}' has no active shards on this node"),
                ),
                now,
            );
            return;
        }
        let coord_id = self.alloc_id();
        let coord_deadline = if deadline_ms != 0 {
            deadline_ms
        } else {
            now.saturating_add(self.lane.cfg.reply_timeout_ms.max(100))
        };
        let awaiting = target_lanes.iter().copied().collect();
        self.ddl_coords.insert(
            coord_id,
            DdlCoordState {
                dest,
                client_instance_id,
                request_id,
                group_name: group_name.clone(),
                ddl_sql: ddl_sql.clone(),
                pending_create_group,
                deadline_ms: coord_deadline,
                phase: DdlPhase::Preparing,
                target_lanes: target_lanes.clone(),
                awaiting,
                prepared_ok: Vec::new(),
                max_schema_version: 1,
                first_err: None,
            },
        );
        for lane_idx in target_lanes {
            if lane_idx == self.lane.lane_idx {
                self.handle_local_prepare_ddl(
                    self.lane.lane_idx,
                    coord_id,
                    client_instance_id,
                    request_id,
                    group_name.clone(),
                    ddl_sql.clone(),
                    now,
                );
            } else if !self.send_mesh(
                lane_idx,
                LaneMsg::PrepareDdl {
                    from_lane: self.lane.lane_idx,
                    coord_id,
                    client_instance_id,
                    request_id,
                    group_name: group_name.clone(),
                    ddl_sql: ddl_sql.clone(),
                },
            ) {
                let err = make_err_payload(
                    ErrorCode::Overloaded,
                    "cross-lane DDL prepare queue full".to_string(),
                    self.lane.routes.latest_route_epoch(),
                    self.lane.node_id,
                    self.lane.owner_addr.clone(),
                );
                self.on_prepare_ddl_resp(coord_id, lane_idx, Err(err), now);
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn handle_local_prepare_ddl(
        &mut self,
        from_lane: usize,
        coord_id: u64,
        client_instance_id: u64,
        request_id: u64,
        group_name: String,
        ddl_sql: String,
        now: u64,
    ) {
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.handle_local_prepare_ddl_inner(
                from_lane,
                coord_id,
                client_instance_id,
                request_id,
                group_name,
                ddl_sql,
                now,
            );
        }));
        if let Err(payload) = res {
            let msg = panic_payload_msg(payload);
            self.record_lane_panic(0, &msg, now);
            let err = make_err_payload(
                ErrorCode::IoError,
                format!("internal error during DDL prepare: {msg}"),
                self.lane.routes.latest_route_epoch(),
                self.lane.node_id,
                self.lane.owner_addr.clone(),
            );
            let lane_idx = self.lane.lane_idx;
            if from_lane == lane_idx {
                self.on_prepare_ddl_resp(coord_id, lane_idx, Err(err), now);
            } else {
                self.send_mesh_or_warn(
                    from_lane,
                    LaneMsg::PrepareDdlResp {
                        coord_id,
                        lane_idx,
                        result: Err(err),
                    },
                    now,
                    "dropped PrepareDdlResp after panic",
                );
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_local_prepare_ddl_inner(
        &mut self,
        from_lane: usize,
        coord_id: u64,
        client_instance_id: u64,
        request_id: u64,
        group_name: String,
        ddl_sql: String,
        now: u64,
    ) {
        if let Err(err) = self.lane.require_valid_host_lease(now) {
            let lane_idx = self.lane.lane_idx;
            if from_lane == lane_idx {
                self.on_prepare_ddl_resp(coord_id, lane_idx, Err(err), now);
            } else {
                self.send_mesh_or_warn(
                    from_lane,
                    LaneMsg::PrepareDdlResp {
                        coord_id,
                        lane_idx,
                        result: Err(err),
                    },
                    now,
                    "dropped PrepareDdlResp on full mesh queue",
                );
            }
            return;
        }
        let sids = self
            .lane
            .active_group_shards_on_lane(&group_name, self.lane.lane_idx);
        for sid in sids {
            if self.needs_offlane_open(sid) {
                self.enqueue_shard_open(
                    sid,
                    WaitingOpen::PrepareDdl {
                        from_lane,
                        coord_id,
                        client_instance_id,
                        request_id,
                        group_name,
                        ddl_sql,
                    },
                );
                return;
            }
        }
        let result = self
            .lane
            .prepare_ddl(client_instance_id, request_id, &group_name, &ddl_sql, now);
        let lane_idx = self.lane.lane_idx;
        if from_lane == lane_idx {
            self.on_prepare_ddl_resp(coord_id, lane_idx, result, now);
        } else {
            self.send_mesh_or_warn(
                from_lane,
                LaneMsg::PrepareDdlResp {
                    coord_id,
                    lane_idx,
                    result,
                },
                now,
                "dropped PrepareDdlResp on full mesh queue",
            );
        }
    }

    pub(super) fn handle_local_commit_ddl(
        &mut self,
        from_lane: usize,
        coord_id: u64,
        client_instance_id: u64,
        request_id: u64,
        now: u64,
    ) {
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.handle_local_commit_ddl_inner(
                from_lane,
                coord_id,
                client_instance_id,
                request_id,
                now,
            );
        }));
        if let Err(payload) = res {
            let msg = panic_payload_msg(payload);
            self.record_lane_panic(0, &msg, now);
            let err = make_err_payload(
                ErrorCode::IoError,
                format!("internal error during DDL commit: {msg}"),
                self.lane.routes.latest_route_epoch(),
                self.lane.node_id,
                self.lane.owner_addr.clone(),
            );
            let lane_idx = self.lane.lane_idx;
            if from_lane == lane_idx {
                self.on_commit_ddl_resp(coord_id, lane_idx, Err(err), now);
            } else {
                self.send_mesh_or_warn(
                    from_lane,
                    LaneMsg::CommitDdlResp {
                        coord_id,
                        lane_idx,
                        result: Err(err),
                    },
                    now,
                    "dropped CommitDdlResp after panic",
                );
            }
        }
    }

    fn handle_local_commit_ddl_inner(
        &mut self,
        from_lane: usize,
        coord_id: u64,
        client_instance_id: u64,
        request_id: u64,
        now: u64,
    ) {
        let lane_idx = self.lane.lane_idx;
        if let Err(err) = self.lane.require_valid_host_lease(now) {
            if from_lane == lane_idx {
                self.on_commit_ddl_resp(coord_id, lane_idx, Err(err), now);
            } else {
                self.send_mesh_or_warn(
                    from_lane,
                    LaneMsg::CommitDdlResp {
                        coord_id,
                        lane_idx,
                        result: Err(err),
                    },
                    now,
                    "dropped CommitDdlResp on full mesh queue",
                );
            }
            return;
        }
        let shard_ids: Vec<u64> = self
            .lane
            .prepared_ddls
            .get(&(client_instance_id, request_id))
            .map(|p| p.shard_snapshots.iter().map(|(sid, _)| *sid).collect())
            .unwrap_or_default();
        let res = self.lane.commit_ddl(client_instance_id, request_id, now);
        if res.is_err() || shard_ids.is_empty() || self.lane.lfs_bridge.is_none() {
            if from_lane == lane_idx {
                self.on_commit_ddl_resp(coord_id, lane_idx, res, now);
            } else {
                self.send_mesh_or_warn(
                    from_lane,
                    LaneMsg::CommitDdlResp {
                        coord_id,
                        lane_idx,
                        result: res,
                    },
                    now,
                    "dropped CommitDdlResp on full mesh queue",
                );
            }
            return;
        }
        let ver = res.clone().unwrap_or(1);
        self.pending_ddl_wals.insert(
            (from_lane, coord_id),
            PendingDdlWal {
                from_lane,
                coord_id,
                remaining_shards: shard_ids.len(),
                schema_version: ver,
                first_err: None,
            },
        );
        for sid in shard_ids {
            self.finalize_with_wal_barrier(
                sid,
                WalDoneAction::DdlCommitReply {
                    from_lane,
                    coord_id,
                    lane_idx,
                    result: res.clone(),
                },
                now,
            );
        }
    }

    pub(super) fn on_prepare_ddl_resp(
        &mut self,
        coord_id: u64,
        lane_idx: usize,
        result: Result<u64, RpcErrorPayload>,
        now: u64,
    ) {
        let action = {
            let Some(st) = self.ddl_coords.get_mut(&coord_id) else {
                return;
            };
            st.awaiting.remove(&lane_idx);
            match result {
                Ok(ver) => {
                    st.prepared_ok.push(lane_idx);
                    st.max_schema_version = st.max_schema_version.max(ver);
                }
                Err(err) => {
                    if st.first_err.is_none() {
                        st.first_err = Some(err);
                    }
                }
            }
            if !st.awaiting.is_empty() {
                return;
            }
            if st.first_err.is_none() {
                st.phase = DdlPhase::Committing;
                st.awaiting = st.target_lanes.iter().copied().collect();
                Some((
                    true,
                    st.target_lanes.clone(),
                    st.client_instance_id,
                    st.request_id,
                ))
            } else if st.prepared_ok.is_empty() {
                let err = st.first_err.clone();
                let dest = st.dest.clone();
                self.ddl_coords.remove(&coord_id);
                if let Some(e) = err {
                    self.send_response(dest, RpcResponse::Error(e), now);
                }
                return;
            } else {
                st.phase = DdlPhase::Aborting;
                st.awaiting = st.prepared_ok.iter().copied().collect();
                Some((
                    false,
                    st.prepared_ok.clone(),
                    st.client_instance_id,
                    st.request_id,
                ))
            }
        };
        if let Some((commit, lanes, cid, rid)) = action {
            for target in lanes {
                if commit {
                    if target == self.lane.lane_idx {
                        self.handle_local_commit_ddl(self.lane.lane_idx, coord_id, cid, rid, now);
                    } else if !self.send_mesh(
                        target,
                        LaneMsg::CommitDdl {
                            from_lane: self.lane.lane_idx,
                            coord_id,
                            client_instance_id: cid,
                            request_id: rid,
                        },
                    ) {
                        let err = make_err_payload(
                            ErrorCode::Overloaded,
                            "cross-lane DDL commit queue full".to_string(),
                            self.lane.routes.latest_route_epoch(),
                            self.lane.node_id,
                            self.lane.owner_addr.clone(),
                        );
                        self.on_commit_ddl_resp(coord_id, target, Err(err), now);
                    }
                } else if target == self.lane.lane_idx {
                    self.lane.abort_ddl(cid, rid, now);
                    self.on_abort_ddl_resp(coord_id, self.lane.lane_idx, now);
                } else if !self.send_mesh(
                    target,
                    LaneMsg::AbortDdl {
                        from_lane: self.lane.lane_idx,
                        coord_id,
                        client_instance_id: cid,
                        request_id: rid,
                    },
                ) {
                    self.on_abort_ddl_resp(coord_id, target, now);
                }
            }
        }
    }

    pub(super) fn on_commit_ddl_resp(
        &mut self,
        coord_id: u64,
        lane_idx: usize,
        result: Result<u64, RpcErrorPayload>,
        now: u64,
    ) {
        let finished = if let Some(st) = self.ddl_coords.get_mut(&coord_id) {
            st.awaiting.remove(&lane_idx);
            match result {
                Ok(ver) => st.max_schema_version = st.max_schema_version.max(ver),
                Err(e) => {
                    if st.first_err.is_none() {
                        st.first_err = Some(e);
                    }
                }
            }
            st.awaiting.is_empty()
        } else {
            false
        };
        if finished {
            if let Some(st) = self.ddl_coords.remove(&coord_id) {
                let resp = match st.first_err {
                    Some(e) => RpcResponse::Error(e),
                    None => {
                        let req_id = self.alloc_id();
                        if !self.push_offload(BgOffloadReq::PersistDdlHistory {
                            req_id,
                            group_name: st.group_name.clone(),
                            create_group: st.pending_create_group,
                            ddl_sql: st.ddl_sql,
                            created_at_ms: now,
                        }) {
                            self.send_response(
                                st.dest,
                                self.err_resp(
                                    ErrorCode::Overloaded,
                                    "offload queue full; cannot persist ShardZero".to_string(),
                                ),
                                now,
                            );
                            return;
                        }
                        self.pending_bg.insert(
                            req_id,
                            PendingBgOp::PersistDdlGroup {
                                dest: st.dest,
                                client_instance_id: st.client_instance_id,
                                request_id: st.request_id,
                                group_name: st.group_name,
                                schema_version: st.max_schema_version,
                            },
                        );
                        return;
                    }
                };
                self.send_response(st.dest, resp, now);
            }
        }
    }

    pub(super) fn on_abort_ddl_resp(&mut self, coord_id: u64, lane_idx: usize, now: u64) {
        let finished = if let Some(st) = self.ddl_coords.get_mut(&coord_id) {
            st.awaiting.remove(&lane_idx);
            st.awaiting.is_empty()
        } else {
            false
        };
        if finished {
            if let Some(st) = self.ddl_coords.remove(&coord_id) {
                let resp = match st.first_err {
                    Some(e) => RpcResponse::Error(e),
                    None => self.err_resp(ErrorCode::SqlError, "DDL aborted".to_string()),
                };
                self.send_response(st.dest, resp, now);
            }
        }
    }

    pub(super) fn start_drain_coord(&mut self, dest: ReplyDest, timeout_ms: u64, now: u64) {
        let coord_id = self.alloc_id();
        let eff_timeout = if timeout_ms == 0 {
            self.lane.cfg.reply_timeout_ms.max(100)
        } else {
            timeout_ms
        };
        let deadline_ms = now.saturating_add(eff_timeout);
        let all_lanes: Vec<usize> = (0..self.lane.lanes).collect();
        self.drain_coords.insert(
            coord_id,
            DrainCoordState {
                dest,
                deadline_ms,
                awaiting: all_lanes.iter().copied().collect(),
                drained_shards: 0,
                ok: true,
            },
        );
        for target in all_lanes {
            if target == self.lane.lane_idx {
                self.handle_local_drain(self.lane.lane_idx, coord_id, eff_timeout, now);
            } else if !self.send_mesh(
                target,
                LaneMsg::DrainReq {
                    from_lane: self.lane.lane_idx,
                    coord_id,
                    timeout_ms: eff_timeout,
                },
            ) {
                self.on_drain_resp(coord_id, target, 0, false, now);
            }
        }
    }

    pub(super) fn handle_local_drain(
        &mut self,
        from_lane: usize,
        coord_id: u64,
        timeout_ms: u64,
        now: u64,
    ) {
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.handle_local_drain_inner(from_lane, coord_id, timeout_ms, now);
        }));
        if let Err(payload) = res {
            let msg = panic_payload_msg(payload);
            self.record_lane_panic(0, &msg, now);
            self.finish_local_drain(from_lane, coord_id, 0, false, now);
        }
    }

    fn handle_local_drain_inner(
        &mut self,
        from_lane: usize,
        coord_id: u64,
        timeout_ms: u64,
        now: u64,
    ) {
        let _ = self.lane.reap_expired_txs(now);
        let eff_timeout = if timeout_ms == 0 {
            self.lane.cfg.reply_timeout_ms.max(100)
        } else {
            timeout_ms
        };
        let deadline_ms = now.saturating_add(eff_timeout);
        let sids = self.lane.shards.shard_ids();
        let mut drained_shards = 0u32;
        let mut ok = true;
        let mut awaiting_flushes = 0usize;
        for sid in sids {
            let is_split = self.lane.shards.get(sid).is_some_and(|s| s.state == "split")
                || self.lane.routes.get_shard(sid).is_some_and(|r| r.state == "split");
            if is_split {
                self.lane.shards.remove(sid);
                self.lane.wal_sinks.remove(&sid);
                continue;
            }
            let (is_dirty, has_pending, busy) = match self.lane.shards.get(sid) {
                Some(s) => (
                    s.dirty,
                    s.pending_reload.is_some(),
                    s.flush_in_flight
                        || s.compact_in_flight
                        || s.splitting
                        || s.pending_wal_commit
                        || s.active_query_readers > 0,
                ),
                None => continue,
            };
            if has_pending || busy {
                ok = false;
                continue;
            }
            if is_dirty {
                match self.lane.build_flush_batch_in_memory(sid, now) {
                    Ok(Some(batch)) => {
                        let dropped_snap = batch.dropped_cfs_snapshot.clone();
                        let ssts_snap = batch.uncommitted_ssts_snapshot.clone();
                        let req_id = self.alloc_id();
                        if !self.push_offload(BgOffloadReq::FlushBuiltSsts {
                            req_id,
                            batch: Box::new(batch),
                            trim_wal: true,
                        }) {
                            self.lane.abort_flush_in_flight(sid);
                            ok = false;
                            continue;
                        }
                        self.pending_bg.insert(
                            req_id,
                            PendingBgOp::DrainFlush {
                                from_lane,
                                coord_id,
                                shard_id: sid,
                                dropped_cfs_snapshot: dropped_snap,
                                uncommitted_ssts_snapshot: ssts_snap,
                            },
                        );
                        awaiting_flushes += 1;
                    }
                    Ok(None) => drained_shards = drained_shards.saturating_add(1),
                    Err(e) => {
                        if let Some(log) = self.lane.logger.as_mut() {
                            log.warn_fields(
                                now.saturating_mul(1000),
                                morze_logging::TAG_SYSTEM,
                                morze_logging::LogFields::new()
                                    .shard_id(sid)
                                    .msg(&e),
                            );
                        }
                        ok = false;
                    }
                }
            } else {
                drained_shards = drained_shards.saturating_add(1);
            }
        }
        if awaiting_flushes == 0 {
            self.finish_local_drain(from_lane, coord_id, drained_shards, ok, now);
        } else {
            self.local_drains.insert(
                (from_lane, coord_id),
                LocalDrainState {
                    from_lane,
                    coord_id,
                    deadline_ms,
                    awaiting_flushes,
                    drained_shards,
                    ok,
                },
            );
        }
    }

    pub(super) fn finish_local_drain(
        &mut self,
        from_lane: usize,
        coord_id: u64,
        drained_shards: u32,
        ok: bool,
        now: u64,
    ) {
        let lane_idx = self.lane.lane_idx;
        if from_lane == lane_idx {
            self.on_drain_resp(coord_id, lane_idx, drained_shards, ok, now);
        } else {
            self.send_mesh_or_warn(
                from_lane,
                LaneMsg::DrainResp {
                    coord_id,
                    lane_idx,
                    drained_shards,
                    ok,
                },
                now,
                "dropped DrainResp on full mesh queue",
            );
        }
    }

    pub(super) fn on_drain_resp(
        &mut self,
        coord_id: u64,
        lane_idx: usize,
        drained_shards: u32,
        ok: bool,
        now: u64,
    ) {
        let finished = if let Some(st) = self.drain_coords.get_mut(&coord_id) {
            st.awaiting.remove(&lane_idx);
            st.drained_shards = st.drained_shards.saturating_add(drained_shards);
            st.ok &= ok;
            st.awaiting.is_empty()
        } else {
            false
        };
        if finished {
            if let Some(st) = self.drain_coords.remove(&coord_id) {
                self.send_response(
                    st.dest,
                    RpcResponse::Drain {
                        drained_shards: st.drained_shards,
                        ok: st.ok,
                    },
                    now,
                );
            }
        }
    }
}
