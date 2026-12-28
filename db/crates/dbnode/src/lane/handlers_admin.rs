//! Administrative, storage, routing, and outbox RPC handlers (`Ddl`, `Split`,
//! `Compact`, `ScanRange`, `SkipScanPrefixes`, `OutboxApply`, `QueryOutbox`,
//! `TempPin`, `SyncRoutes`, `Health`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use morze_logging::{TAG_COMPACT, TAG_OUTBOX, TAG_SPLIT};
use morze_lsm::{LsmGet, SstMeta};
use morzedb_proto::{
    ErrorCode, KvPair, OutboxEntry, OutboxWatermark, RpcResponse, MAX_ROWS_PER_PAGE, MAX_WATERMARKS,
};
use morzedb_sql::catalog::validate_split_key_for_group;
use morzedb_sql::ddl::{parse_statements, MorzeStmt};
use morzedb_sql::udf::morze_next_prefix;
use morzedb_turso_lsm::store::drive_cursor_op;
use morzedb_turso_lsm::wal::{FLAG_HAS_OUTBOX_ROWS, RESP_DDL, RESP_EXEC};
use turso_core::{RowStorageEngine, Value};

use crate::cleanup::{
    defer_compaction_release, discard_staged_compaction, stage_compaction_cf,
    stage_major_compaction_cf,
};
use crate::cluster::now_ms;
use crate::meta::ShardRecord;
use crate::outbox::MAX_TEMP_PIN_TTL_MS;

use super::handlers_sql::exec_sql_on_shard_bound;
use super::shard::{
    encode_outbox_record, sys_ob_key, sys_wm_key, AppliedOutboxRecord, SYS_KEY_GROUP_DDL_SEQ,
    SYS_KEY_NEXT_LSN,
};
use super::sql_helpers::has_top_level_tx_control;
use super::{
    rpc_err, BgJob, ClusterChunkStore, LaneInner, LaneState, DEFAULT_TEMP_PIN_TTL_MS,
    MAX_OUTBOX_APPLIED, M_CTR_COMPACTIONS, M_CTR_SPLITS, M_CTR_WAL_COMMITS, SYS_META_CF_ID,
};

pub(super) fn handle_ddl(
    lane: &LaneState,
    group_name: String,
    ddl_sql: String,
    request_id: u64,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    if has_top_level_tx_control(&ddl_sql) {
        return rpc_err(
            ErrorCode::SqlError,
            "explicit transaction control statements (BEGIN/COMMIT/ROLLBACK/END) are not allowed in Ddl",
            st.shard_zero.latest_route_epoch(),
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    let strategy = match parse_statements(&ddl_sql) {
        Ok(stmts) => stmts
            .iter()
            .find_map(|s| match s {
                MorzeStmt::CreateTableGroup(g) => Some(format!("{:?}", g.strategy)),
                _ => None,
            })
            .unwrap_or_else(|| "Hash".to_string()),
        Err(e) => {
            return rpc_err(
                ErrorCode::SqlError,
                e.to_string(),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    };

    // Check existing table group shards owned by this lane for a cached
    // request_id or lock contention BEFORE calling register_table_group so
    // retried/conflicted DDLs do not append duplicate ddl_history entries.
    if request_id != 0 {
        if let Some(existing_group) = st
            .shard_zero
            .table_groups()
            .into_iter()
            .find(|g| g.group_name == group_name)
        {
            let existing_sids: Vec<u64> = st
                .shard_zero
                .all_shard_ids()
                .into_iter()
                .filter_map(|sid| st.shard_zero.get_shard(sid))
                .filter(|r| {
                    r.shard_id != 0
                        && r.state != "split"
                        && r.group_id == existing_group.group_id
                        && r.owner_node_id == st.node_id
                        && r.owner_lane == st._lane_idx as u16
                })
                .map(|r| r.shard_id)
                .collect();
            for sid in existing_sids {
                if let Some(shard) = st.open_shards.get_mut(sid) {
                    if let Some(cached) = shard.dedupe.get(request_id) {
                        return cached;
                    }
                    if shard.lock.locked {
                        return rpc_err(
                            ErrorCode::Overloaded,
                            format!("shard {sid} locked by active transaction"),
                            st.shard_zero.latest_route_epoch(),
                            st.node_id,
                            st.owner_addr.clone(),
                        );
                    }
                }
            }
        }
    }

    let (group_rec, group_ddl_seq) = st
        .shard_zero
        .register_table_group_with_seq(&group_name, &strategy, &ddl_sql);

    // Propagate DDL only to active shards belonging to this table group owned by this node AND lane.
    let mut target_shard_ids: Vec<(u64, u64)> = st
        .shard_zero
        .all_shard_ids()
        .into_iter()
        .filter_map(|sid| st.shard_zero.get_shard(sid))
        .filter(|r| {
            r.shard_id != 0
                && r.state != "split"
                && r.group_id == group_rec.group_id
                && r.owner_node_id == st.node_id
                && r.owner_lane == st._lane_idx as u16
        })
        .map(|r| (r.shard_id, r.group_id))
        .collect();

    if target_shard_ids.is_empty() {
        let fallback_id = 1u64;
        let can_use_fallback = match st.shard_zero.get_shard(fallback_id) {
            None => true,
            Some(existing) => {
                existing.state != "split"
                    && existing.group_id == group_rec.group_id
                    && existing.owner_node_id == st.node_id
                    && existing.owner_lane == st._lane_idx as u16
            }
        };
        if can_use_fallback {
            let shard_rec = st.shard_zero.ensure_shard(
                fallback_id,
                group_rec.group_id,
                st.node_id,
                &st.owner_addr,
                st.lease_status.epoch(),
            );
            st.shard_zero
                .set_owner_lane(fallback_id, st.owner_lane_for(fallback_id));
            target_shard_ids.push((shard_rec.shard_id, shard_rec.group_id));
        }
    }

    let max_vm_steps = st.max_vm_steps;
    let base_committed_seq = st.committed_seq;
    let resp = RpcResponse::Ddl {
        schema_version: group_rec.schema_version,
    };
    let mut total_wal_frames = 0u64;
    let mut max_next_lsn = base_committed_seq;
    for (sid, gid) in target_shard_ids {
        let shard = match st.ensure_shard_open_ex(
            sid,
            gid,
            if group_ddl_seq > 0 {
                Some(group_ddl_seq)
            } else {
                None
            },
        ) {
            Ok(s) => s,
            Err(e) => {
                if total_wal_frames == 0 {
                    st.shard_zero
                        .rollback_last_ddl(group_rec.group_id, group_ddl_seq);
                }
                return rpc_err(
                    ErrorCode::IoError,
                    e,
                    st.shard_zero.latest_route_epoch(),
                    st.node_id,
                    st.owner_addr.clone(),
                );
            }
        };
        if let Some(cached) = shard.dedupe.get(request_id) {
            if total_wal_frames == 0 {
                st.shard_zero
                    .rollback_last_ddl(group_rec.group_id, group_ddl_seq);
            }
            return cached;
        }
        if !shard.lock.try_acquire() {
            if total_wal_frames == 0 {
                st.shard_zero
                    .rollback_last_ddl(group_rec.group_id, group_ddl_seq);
            }
            return rpc_err(
                ErrorCode::Overloaded,
                format!("shard {sid} locked by active transaction"),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
        }
        let prev_ddl_len = shard.ddl_log.len();
        let prev_next_ddl_seq = shard.next_ddl_seq;
        let prev_gddl_seq = shard.last_group_ddl_seq;
        let prev_dropped_cfs = shard.uncommitted_dropped_cfs.clone();
        let prev_uncommitted_ssts = shard.uncommitted_ssts.clone();
        let prev_catalog = shard.catalog.clone();
        if let Err(e) = shard.db.execute("BEGIN") {
            shard.lock.release();
            if total_wal_frames == 0 {
                st.shard_zero
                    .rollback_last_ddl(group_rec.group_id, group_ddl_seq);
            }
            let err_resp = rpc_err(
                ErrorCode::SqlError,
                format!("BEGIN failed: {e}"),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
            lane.apply_pending_reloads();
            return err_resp;
        }
        if let Err(e) = exec_sql_on_shard_bound(shard, &ddl_sql, &[], true, max_vm_steps) {
            let _ = shard.db.execute("ROLLBACK");
            let _ = shard.db.engine.rollback();
            shard.ddl_log.truncate(prev_ddl_len);
            shard.next_ddl_seq = prev_next_ddl_seq;
            shard.last_group_ddl_seq = prev_gddl_seq;
            shard.uncommitted_dropped_cfs = prev_dropped_cfs;
            shard.uncommitted_ssts = prev_uncommitted_ssts;
            shard.catalog = prev_catalog;
            shard.lock.release();
            if total_wal_frames == 0 {
                st.shard_zero
                    .rollback_last_ddl(group_rec.group_id, group_ddl_seq);
            }
            let err_resp = rpc_err(
                ErrorCode::SqlError,
                e,
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
            lane.apply_pending_reloads();
            return err_resp;
        }
        if group_ddl_seq > 0 {
            let _ = shard.db.engine.stage_system_put(
                SYS_META_CF_ID,
                SYS_KEY_GROUP_DDL_SEQ.to_vec(),
                group_ddl_seq.to_be_bytes().to_vec(),
            );
            shard.last_group_ddl_seq = shard.last_group_ddl_seq.max(group_ddl_seq);
        }
        let tx_seq = max_next_lsn.max(shard.next_lsn);
        let next_lsn = tx_seq.saturating_add(1);
        let _ = shard.db.engine.set_next_tx_seq(tx_seq);
        let _ = shard.db.engine.stage_system_put(
            SYS_META_CF_ID,
            SYS_KEY_NEXT_LSN.to_vec(),
            next_lsn.to_be_bytes().to_vec(),
        );
        shard
            .db
            .engine
            .set_pending_commit_meta_with_kind(request_id, group_rec.schema_version, RESP_DDL);
        if let Err(e) = shard.db.execute("COMMIT") {
            let _ = shard.db.execute("ROLLBACK");
            let _ = shard.db.engine.rollback();
            shard.ddl_log.truncate(prev_ddl_len);
            shard.next_ddl_seq = prev_next_ddl_seq;
            shard.last_group_ddl_seq = prev_gddl_seq;
            shard.uncommitted_dropped_cfs = prev_dropped_cfs;
            shard.uncommitted_ssts = prev_uncommitted_ssts;
            shard.catalog = prev_catalog;
            shard.lock.release();
            if total_wal_frames == 0 {
                st.shard_zero
                    .rollback_last_ddl(group_rec.group_id, group_ddl_seq);
            }
            let err_resp = rpc_err(
                ErrorCode::IoError,
                e.to_string(),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
            lane.apply_pending_reloads();
            return err_resp;
        }
        total_wal_frames = total_wal_frames.saturating_add(shard.wal_sink.take_frames_committed());
        max_next_lsn = max_next_lsn.max(next_lsn);
        shard.next_lsn = shard.next_lsn.max(next_lsn);
        shard.dirty = true;
        shard.dedupe.insert(request_id, resp.clone());
        shard.lock.release();
    }
    lane.apply_pending_reloads();
    let st = unsafe { lane.get_mut() };
    for _ in 0..total_wal_frames {
        st.metrics.inc_counter(M_CTR_WAL_COMMITS);
    }
    st.committed_seq = st.committed_seq.max(max_next_lsn);
    if st.open_shards.contains(0) {
        let _ = st.sync_sys_table_groups_on_shard0();
    }
    if let Err(e) = st.shard_zero.save_snapshot(st.cluster_store.as_ref()) {
        return rpc_err(
            ErrorCode::IoError,
            format!("persist ShardZero after DDL failed: {e}"),
            st.shard_zero.latest_route_epoch(),
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    resp
}

pub(super) fn handle_split(
    lane: &LaneState,
    shard_id: u64,
    split_key: Vec<u8>,
    request_id: u64,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    st.metrics.inc_counter(M_CTR_SPLITS);
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    if request_id != 0 {
        if let Some((_, cached)) = st
            .split_dedupe
            .iter()
            .find(|((sid, rid), _)| *sid == shard_id && *rid == request_id)
        {
            return cached.clone();
        }
        if let Some(parent) = st.open_shards.get_mut(shard_id) {
            if let Some(cached) = parent.dedupe.get(request_id) {
                return cached;
            }
        }
    }
    let parent_rec = match st.check_shard_epoch(shard_id, 0, true) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let parent_group_name = st
        .shard_zero
        .table_groups()
        .into_iter()
        .find(|g| g.group_id == parent_rec.group_id)
        .map(|g| g.group_name);
    let store = Arc::clone(&st.cluster_store);
    let mut next_sst_cid = st.next_sst_chunk_id;

    let split_outcome: Result<_, (ErrorCode, String, bool)> = (|| {
        let parent = st
            .ensure_shard_open(shard_id, parent_rec.group_id)
            .map_err(|e| (ErrorCode::IoError, e, false))?;
        if let Some(cached) = parent.dedupe.get(request_id) {
            return Ok(Err(cached));
        }
        if parent.lock.locked {
            return Err((
                ErrorCode::ShardSplitting,
                format!("cannot split shard {shard_id}: locked by active transaction"),
                false,
            ));
        }
        // Validate split key against table group metadata when a matching group exists in catalog.
        let split_err = parent_group_name
            .as_deref()
            .and_then(|name| parent.catalog.get_group(name))
            .and_then(|group_meta| {
                let tables: Vec<_> = group_meta.tables.values().cloned().collect();
                validate_split_key_for_group(group_meta, &tables, &split_key)
                    .err()
                    .map(|e| e.to_string())
            });
        if let Some(msg) = split_err {
            return Err((ErrorCode::InvalidArgument, msg, false));
        }

        parent.stmt_cache.invalidate_all();

        // Flush all pending WAL frames and dirty memtables across all CFs (including SYS_META_CF_ID).
        parent
            .wal_sink
            .flush_group()
            .map_err(|e| (ErrorCode::IoError, e, false))?;
        parent
            .flush_all_memtables(store.as_ref(), &mut next_sst_cid)
            .map_err(|e| (ErrorCode::IoError, e, false))?;

        let split_res = match parent
            .db
            .engine
            .with_lsm(|lsm| lsm.manifest().split_manifest(&split_key))
        {
            Ok(Ok(r)) => r,
            Ok(Err(e)) => {
                return Err((ErrorCode::InvalidArgument, e.to_string(), true));
            }
            Err(e) => {
                return Err((ErrorCode::IoError, e.to_string(), true));
            }
        };

        let mut left_manifest = split_res.left;
        let mut right_manifest = split_res.right;
        let mut shared_set = BTreeSet::new();
        for meta in left_manifest
            .iter_all_ssts()
            .chain(right_manifest.iter_all_ssts())
        {
            if meta.shared {
                shared_set.insert(meta.chunk_id_128());
            }
        }

        // Copy ALL SYS_META_CF_ID SSTs UNCLAMPED into BOTH children so DDL logs,
        // watermarks, outbox records, pins, and LSN survive zero-copy splits intact.
        let sys_levels: Vec<Vec<SstMeta>> = parent
            .db
            .engine
            .with_lsm(|lsm| {
                lsm.manifest()
                    .cf_levels(SYS_META_CF_ID)
                    .map(|lvls| lvls.to_vec())
                    .unwrap_or_default()
            })
            .unwrap_or_default();
        if !sys_levels.is_empty() {
            left_manifest.extra_cfs.remove(&SYS_META_CF_ID);
            right_manifest.extra_cfs.remove(&SYS_META_CF_ID);
            let left_sys = left_manifest.cf_levels_mut(SYS_META_CF_ID, sys_levels.len());
            let right_sys = right_manifest.cf_levels_mut(SYS_META_CF_ID, sys_levels.len());
            for (lvl_idx, lvl) in sys_levels.into_iter().enumerate() {
                for mut meta in lvl {
                    meta.clamp_low = None;
                    meta.clamp_high = None;
                    meta.shared = true;
                    shared_set.insert(meta.chunk_id_128());
                    left_sys[lvl_idx].push(meta.clone());
                    right_sys[lvl_idx].push(meta);
                }
            }
        }

        let left_size: u64 = left_manifest
            .iter_all_ssts()
            .map(|m| m.size_bytes)
            .fold(0u64, u64::saturating_add);
        let right_size: u64 = right_manifest
            .iter_all_ssts()
            .map(|m| m.size_bytes)
            .fold(0u64, u64::saturating_add);
        parent
            .wal_sink
            .seal_active_segment()
            .map_err(|e| (ErrorCode::IoError, e, true))?;
        Ok(Ok((
            left_manifest.encode(),
            right_manifest.encode(),
            left_size,
            right_size,
            shared_set.into_iter().collect::<Vec<u128>>(),
        )))
    })();
    // Always persist advanced SST chunk ID counter even if flush/split failed.
    st.next_sst_chunk_id = next_sst_cid;
    let (left_manifest_bytes, right_manifest_bytes, left_size, right_size, shared_ssts) =
        match split_outcome {
            Ok(Ok(v)) => v,
            Ok(Err(cached)) => return cached,
            Err((code, msg, persist_parent)) => {
                if persist_parent {
                    let _ = st.flush_shard(shard_id);
                }
                return rpc_err(
                    code,
                    msg,
                    parent_rec.route_epoch,
                    st.node_id,
                    st.owner_addr.clone(),
                );
            }
        };

    let left_id = st.shard_zero.alloc_shard_id();
    let right_id = st.shard_zero.alloc_shard_id();
    let left_cid = match LaneInner::shard_manifest_chunk_id(left_id, st.node_id, 1) {
        Ok(c) => c,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                parent_rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    let right_cid = match LaneInner::shard_manifest_chunk_id(right_id, st.node_id, 1) {
        Ok(c) => c,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                parent_rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };

    if let Err(e) = st.cluster_store.put_chunk(left_cid, left_manifest_bytes) {
        return rpc_err(
            ErrorCode::IoError,
            e,
            parent_rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    if let Err(e) = st.cluster_store.put_chunk(right_cid, right_manifest_bytes) {
        let _ = st.cluster_store.delete_chunk(left_cid);
        return rpc_err(
            ErrorCode::IoError,
            e,
            parent_rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }

    let left_rec = ShardRecord {
        shard_id: left_id,
        group_id: parent_rec.group_id,
        low_key: parent_rec.low_key.clone(),
        high_key: split_key.clone(),
        owner_node_id: st.node_id,
        owner_addr: st.owner_addr.clone(),
        owner_lane: st.owner_lane_for(left_id),
        host_lease_epoch: st.lease_status.epoch(),
        log_manifest_chunk_id: 0,
        manifest_chunk_id: left_cid,
        manifest_gen: 1,
        route_epoch: 0,
        size_bytes: left_size,
        state: "active".to_string(),
    };
    let right_rec = ShardRecord {
        shard_id: right_id,
        group_id: parent_rec.group_id,
        low_key: split_key.clone(),
        high_key: parent_rec.high_key.clone(),
        owner_node_id: st.node_id,
        owner_addr: st.owner_addr.clone(),
        owner_lane: st.owner_lane_for(right_id),
        host_lease_epoch: st.lease_status.epoch(),
        log_manifest_chunk_id: 0,
        manifest_chunk_id: right_cid,
        manifest_gen: 1,
        route_epoch: 0,
        size_bytes: right_size,
        state: "active".to_string(),
    };

    let new_route_epoch = match st.shard_zero.apply_split_and_save(
        shard_id,
        &split_key,
        left_rec,
        right_rec,
        &shared_ssts,
        st.cluster_store.as_ref(),
    ) {
        Ok(Ok(ep)) => ep,
        Ok(Err(e)) => {
            let _ = st.cluster_store.delete_chunk(left_cid);
            let _ = st.cluster_store.delete_chunk(right_cid);
            return rpc_err(
                ErrorCode::InvalidArgument,
                e,
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
        }
        Err(e) => {
            let _ = st.cluster_store.delete_chunk(left_cid);
            let _ = st.cluster_store.delete_chunk(right_cid);
            return rpc_err(
                ErrorCode::IoError,
                format!("persist ShardZero after Split failed: {e}"),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    };

    let cache_gen = st.shard_zero.route_gen();
    st.shard_route_cache.remove(&shard_id);
    if let Some(lr) = st.shard_zero.get_shard(left_id) {
        st.shard_route_cache.insert(left_id, (cache_gen, lr));
    }
    if let Some(rr) = st.shard_zero.get_shard(right_id) {
        st.shard_route_cache.insert(right_id, (cache_gen, rr));
    }

    st.logger.info(
        st.cached_ts_us,
        TAG_SPLIT,
        request_id,
        shard_id,
        new_route_epoch as i64,
        0,
        "zero-copy shard split committed",
    );

    let resp = RpcResponse::Split {
        left_shard_id: left_id,
        right_shard_id: right_id,
        route_epoch: new_route_epoch,
    };
    if request_id != 0 {
        let cap = st.dedupe_ring_cap.max(1);
        while st.split_dedupe.len() >= cap {
            st.split_dedupe.pop_front();
        }
        st.split_dedupe
            .push_back(((shard_id, request_id), resp.clone()));
    }
    let _ = st.open_shards.remove(shard_id);
    resp
}

pub(super) fn handle_compact(
    lane: &LaneState,
    shard_id: u64,
    cf_id: Option<u32>,
    force_rewrite_clamped: bool,
    major: bool,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    st.metrics.inc_counter(M_CTR_COMPACTIONS);
    let rec = match st.check_shard_epoch(shard_id, 0, true) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let node_id = st.node_id;
    let store = Arc::clone(&st.cluster_store);
    let shard_zero = st.shard_zero.clone();
    {
        let shard = match st.ensure_shard_open(shard_id, rec.group_id) {
            Ok(s) => s,
            Err(e) => {
                return rpc_err(
                    ErrorCode::IoError,
                    e,
                    rec.route_epoch,
                    st.node_id,
                    st.owner_addr.clone(),
                )
            }
        };
        if shard.lock.locked {
            return rpc_err(
                ErrorCode::Overloaded,
                format!("shard {shard_id} locked by active transaction"),
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    }
    let cf = cf_id.unwrap_or(0);
    let mut files_compacted = 0u64;
    let mut bytes_rewritten = 0u64;
    // Flush memtables durably into ShardZero (rebasing on concurrent bg compaction if
    // needed) BEFORE staging compaction so a lost compaction CAS can never strand or
    // wipe newly flushed L0 SSTs.
    let flushed_bytes = match st.flush_shard_with_bytes(shard_id) {
        Ok(b) => b,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    if flushed_bytes > 0 {
        files_compacted = files_compacted.saturating_add(1);
        bytes_rewritten = bytes_rewritten.saturating_add(flushed_bytes);
    }
    let manifest_gen_before = st
        .shard_zero
        .get_shard(shard_id)
        .map(|r| r.manifest_gen)
        .unwrap_or(0);
    let mut next_chunk_id = st.next_sst_chunk_id;
    let shard = match st.open_shards.shards.get_mut(&shard_id) {
        Some(s) => s,
        None => {
            return RpcResponse::Compact {
                files_compacted,
                bytes_rewritten,
            };
        }
    };

    // Abort compaction if another writer bumped manifest_gen underneath us.
    let (manifest_gen_now, old_manifest_cid) = shard_zero
        .get_shard(shard_id)
        .map(|r| (r.manifest_gen, r.manifest_chunk_id))
        .unwrap_or((0, 0));
    if manifest_gen_now != manifest_gen_before {
        st.next_sst_chunk_id = next_chunk_id;
        st.logger.warn(
            st.cached_ts_us,
            TAG_COMPACT,
            0,
            shard_id,
            manifest_gen_now as i64,
            0,
            "compaction aborted: manifest_gen changed",
        );
        return RpcResponse::Compact {
            files_compacted,
            bytes_rewritten,
        };
    }

    // Stage compaction without committing or deleting any obsolete SST chunk until
    // the new LsmManifest is durably persisted and CAS-committed into ShardZero.
    let staged = shard
        .db
        .engine
        .with_lsm_mut(|lsm| {
            if major {
                stage_major_compaction_cf(lsm, cf, store.as_ref(), &mut next_chunk_id)
            } else {
                stage_compaction_cf(
                    lsm,
                    cf,
                    store.as_ref(),
                    &mut next_chunk_id,
                    force_rewrite_clamped,
                )
            }
        })
        .map_err(|e| e.to_string())
        .and_then(|r| r);
    let Some(mut staged) = (match staged {
        Ok(s) => s,
        Err(e) => {
            st.next_sst_chunk_id = next_chunk_id;
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    }) else {
        st.next_sst_chunk_id = next_chunk_id;
        st.logger.info(
            st.cached_ts_us,
            TAG_COMPACT,
            0,
            shard_id,
            files_compacted as i64,
            0,
            if major {
                "major compaction finished"
            } else {
                "compaction finished"
            },
        );
        return RpcResponse::Compact {
            files_compacted,
            bytes_rewritten,
        };
    };

    let next_gen = manifest_gen_now.saturating_add(1);
    let new_manifest_cid = match LaneInner::shard_manifest_chunk_id(shard_id, node_id, next_gen) {
        Ok(c) => c,
        Err(e) => {
            discard_staged_compaction(&staged, store.as_ref());
            st.next_sst_chunk_id = next_chunk_id;
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    };
    let new_manifest_bytes = staged.new_manifest.encode();
    if let Err(e) = store.put_chunk(new_manifest_cid, new_manifest_bytes) {
        discard_staged_compaction(&staged, store.as_ref());
        st.next_sst_chunk_id = next_chunk_id;
        return rpc_err(
            ErrorCode::IoError,
            e,
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    let new_size_bytes: u64 = staged
        .new_manifest
        .iter_all_ssts()
        .map(|m| m.size_bytes)
        .fold(0u64, u64::saturating_add);

    match shard_zero.update_shard_manifest_fenced(
        shard_id,
        node_id,
        rec.host_lease_epoch,
        manifest_gen_now,
        new_manifest_cid,
        new_size_bytes,
    ) {
        Ok(true) => {}
        Ok(false) => {
            discard_staged_compaction(&staged, store.as_ref());
            let _ = store.delete_chunk(new_manifest_cid);
            st.next_sst_chunk_id = next_chunk_id;
            st.logger.warn(
                st.cached_ts_us,
                TAG_COMPACT,
                0,
                shard_id,
                manifest_gen_now as i64,
                0,
                "compaction aborted: manifest CAS fenced out",
            );
            return RpcResponse::Compact {
                files_compacted,
                bytes_rewritten,
            };
        }
        Err(e) => {
            discard_staged_compaction(&staged, store.as_ref());
            let _ = store.delete_chunk(new_manifest_cid);
            st.next_sst_chunk_id = next_chunk_id;
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    }

    // Only commit in-memory LSM state and defer obsolete SST deletion after
    // ShardZero points at `new_manifest_cid`.
    let _ = shard.db.engine.with_lsm_mut(|lsm| {
        lsm.commit_compaction_cf(cf, staged.new_manifest.clone(), &staged.obsolete_ssts);
        staged.live_chunks = lsm.manifest().all_live_chunk_ids_128();
    });
    defer_compaction_release(&mut staged, &shard_zero);
    let _ = shard.wal_sink.seal_active_segment();
    shard.dirty = false;
    shard.recompute_approx_bytes();
    st.next_sst_chunk_id = next_chunk_id;

    files_compacted = files_compacted.saturating_add(staged.report.files_compacted);
    bytes_rewritten = bytes_rewritten.saturating_add(staged.report.bytes_rewritten);
    let now = now_ms();
    let _ = st.bg_tx.push(BgJob::ShardFlushed {
        shard_id,
        manifest_chunk_id: new_manifest_cid,
        size_bytes: new_size_bytes,
    });
    if old_manifest_cid != 0 {
        let _ = st.bg_tx.push(BgJob::GcManifests {
            obsolete_chunk_id: Some(old_manifest_cid),
            obsolete_at_ms: now,
        });
    }
    for &cid in &staged.report.deferred_chunks {
        let _ = st.bg_tx.push(BgJob::GcManifests {
            obsolete_chunk_id: Some(cid),
            obsolete_at_ms: now,
        });
    }
    let _ = st.bg_tx.push(BgJob::Compact {
        shard_id,
        cf_id,
        force_rewrite_clamped,
    });
    st.logger.info(
        st.cached_ts_us,
        TAG_COMPACT,
        0,
        shard_id,
        files_compacted as i64,
        0,
        if major {
            "major compaction finished"
        } else {
            "compaction finished"
        },
    );
    RpcResponse::Compact {
        files_compacted,
        bytes_rewritten,
    }
}

pub(super) fn handle_scan_range(
    lane: &LaneState,
    shard_id: u64,
    route_epoch: u64,
    cf_id: u32,
    low_key: Vec<u8>,
    high_key: Vec<u8>,
    limit: u32,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    let rec = match st.check_shard_epoch(shard_id, route_epoch, false) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let chunk_store = ClusterChunkStore {
        store: Arc::clone(&st.cluster_store),
    };
    let shard = match st.ensure_shard_open(shard_id, rec.group_id) {
        Ok(s) => s,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    let cap = if limit == 0 {
        MAX_ROWS_PER_PAGE
    } else {
        (limit as usize).min(MAX_ROWS_PER_PAGE)
    };
    let mut pairs = Vec::new();
    let mut has_more = false;
    let mut probe = low_key;
    loop {
        let next = shard
            .db
            .engine
            .with_lsm_mut_no_bump(|lsm| {
                drive_cursor_op(lsm, cf_id, &chunk_store, |c| c.seek_ge(&probe))
            })
            .map_err(|e| e.to_string())
            .and_then(|r| r);
        let (k, v) = match next {
            Ok(Some(kv)) => kv,
            Ok(None) => break,
            Err(e) => {
                return rpc_err(
                    ErrorCode::IoError,
                    e,
                    rec.route_epoch,
                    st.node_id,
                    st.owner_addr.clone(),
                );
            }
        };
        if !high_key.is_empty() && k.as_slice() >= high_key.as_slice() {
            break;
        }
        if pairs.len() >= cap {
            has_more = true;
            break;
        }
        probe = k.clone();
        probe.push(0);
        pairs.push(KvPair { key: k, val: v });
    }
    RpcResponse::ScanRange { pairs, has_more }
}

pub(super) fn handle_skip_scan(
    lane: &LaneState,
    shard_id: u64,
    route_epoch: u64,
    cf_id: u32,
    prefix_len: u32,
    start_key: Vec<u8>,
    limit: u32,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    let rec = match st.check_shard_epoch(shard_id, route_epoch, false) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    if prefix_len == 0 {
        return rpc_err(
            ErrorCode::InvalidArgument,
            "prefix_len must be > 0",
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    let chunk_store = ClusterChunkStore {
        store: Arc::clone(&st.cluster_store),
    };
    let shard = match st.ensure_shard_open(shard_id, rec.group_id) {
        Ok(s) => s,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    let cap = if limit == 0 {
        morzedb_proto::MAX_PREFIXES_PER_SKIP_SCAN
    } else {
        (limit as usize).min(morzedb_proto::MAX_PREFIXES_PER_SKIP_SCAN)
    };
    let plen = prefix_len as usize;
    let mut prefixes = Vec::new();
    let mut has_more = false;
    let mut probe = start_key;
    loop {
        let next = shard
            .db
            .engine
            .with_lsm_mut_no_bump(|lsm| {
                drive_cursor_op(lsm, cf_id, &chunk_store, |c| c.seek_ge(&probe))
            })
            .map_err(|e| e.to_string())
            .and_then(|r| r);
        let (k, _) = match next {
            Ok(Some(kv)) => kv,
            Ok(None) => break,
            Err(e) => {
                return rpc_err(
                    ErrorCode::IoError,
                    e,
                    rec.route_epoch,
                    st.node_id,
                    st.owner_addr.clone(),
                );
            }
        };
        if k.len() < plen {
            let mut next_probe = k;
            next_probe.push(0);
            probe = next_probe;
            continue;
        }
        let prefix = k[..plen].to_vec();
        if prefixes.len() >= cap {
            has_more = true;
            break;
        }
        prefixes.push(prefix.clone());
        match morze_next_prefix(&prefix) {
            Some(next_p) => probe = next_p,
            None => break,
        }
    }
    RpcResponse::SkipScanPrefixes { prefixes, has_more }
}

pub(super) fn handle_outbox_apply(
    lane: &LaneState,
    target_shard_id: u64,
    source_shard_id: u64,
    entries: Vec<OutboxEntry>,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    let rec = match st.check_shard_epoch(target_shard_id, 0, true) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    for pair in entries.windows(2) {
        if pair[1].outbox_seq < pair[0].outbox_seq {
            return rpc_err(
                ErrorCode::InvalidArgument,
                format!(
                    "outbox entries out of order: {} before {}",
                    pair[0].outbox_seq, pair[1].outbox_seq
                ),
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    }
    let base_committed_seq = st.committed_seq;
    let store = Arc::clone(&st.cluster_store);
    let shard = match st.ensure_shard_open(target_shard_id, rec.group_id) {
        Ok(s) => s,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    if !shard.lock.try_acquire() {
        return rpc_err(
            ErrorCode::Overloaded,
            format!("shard {target_shard_id} locked by active transaction"),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    let mut watermark = shard
        .outbox_watermarks
        .get(&source_shard_id)
        .copied()
        .unwrap_or(0);
    let mut applied_count = 0u64;
    let mut staged_any = false;
    let mut pending_refcounts: BTreeMap<Vec<u8>, i64> = BTreeMap::new();
    let mut pending_applied: Vec<AppliedOutboxRecord> = Vec::new();
    for entry in entries {
        if entry.outbox_seq <= watermark {
            continue;
        }
        let key = entry.target_hash.clone();
        let existing = if let Some(&v) = pending_refcounts.get(&key) {
            v
        } else {
            let mut loaded_val: Option<i64> = None;
            let mut loaded = false;
            let mut load_err: Option<String> = None;
            for _step in 0..256 {
                let get_res = shard
                    .db
                    .engine
                    .with_lsm_mut_no_bump(|lsm| lsm.get_cf(0, &key));
                match get_res {
                    Ok(LsmGet::Hit(Some(v))) => {
                        if v.len() >= 8 {
                            loaded_val = Some(i64::from_le_bytes(v[..8].try_into().unwrap()));
                        }
                        loaded = true;
                        break;
                    }
                    Ok(LsmGet::Hit(None)) => {
                        loaded = true;
                        break;
                    }
                    Ok(LsmGet::NeedMeta {
                        sst_id,
                        chunk_id,
                        offset,
                        len,
                    }) => match store.get_range(chunk_id, offset, len) {
                        Ok(bytes) => {
                            if let Err(e) = shard
                                .db
                                .engine
                                .with_lsm_mut_no_bump(|lsm| lsm.on_meta_loaded(sst_id, &bytes))
                            {
                                load_err = Some(e.to_string());
                                break;
                            }
                        }
                        Err(e) => {
                            load_err = Some(e);
                            break;
                        }
                    },
                    Ok(LsmGet::NeedBlock {
                        sst_id,
                        chunk_id,
                        offset,
                        len,
                    }) => match store.get_range(chunk_id, offset, len) {
                        Ok(bytes) => {
                            if let Err(e) = shard.db.engine.with_lsm_mut_no_bump(|lsm| {
                                lsm.on_block_loaded(sst_id, offset, &bytes)
                            }) {
                                load_err = Some(e.to_string());
                                break;
                            }
                        }
                        Err(e) => {
                            load_err = Some(e);
                            break;
                        }
                    },
                    Err(e) => {
                        load_err = Some(e.to_string());
                        break;
                    }
                }
            }
            if let Some(e) = load_err {
                let _ = shard.db.engine.rollback();
                shard.lock.release();
                let err_resp = rpc_err(
                    ErrorCode::IoError,
                    format!("outbox refcount read failed: {e}"),
                    rec.route_epoch,
                    st.node_id,
                    st.owner_addr.clone(),
                );
                lane.apply_pending_reloads();
                return err_resp;
            }
            if !loaded {
                let _ = shard.db.engine.rollback();
                shard.lock.release();
                let err_resp = rpc_err(
                    ErrorCode::IoError,
                    "outbox refcount read exceeded reload step limit",
                    rec.route_epoch,
                    st.node_id,
                    st.owner_addr.clone(),
                );
                lane.apply_pending_reloads();
                return err_resp;
            }
            loaded_val.unwrap_or(0)
        };
        let updated = existing.saturating_add(entry.delta);
        if updated < 0 {
            // Defer negative delta when it would drive the target refcount below
            // zero. Do not apply it or advance the watermark past the last
            // contiguous applied sequence so the source retries once the causal
            // +1 arrives.
            break;
        }
        let ob_val = match encode_outbox_record(&entry.op_kind, &entry.target_hash, entry.delta) {
            Ok(v) => v,
            Err(e) => {
                let _ = shard.db.engine.rollback();
                shard.lock.release();
                let err_resp = rpc_err(
                    ErrorCode::InvalidArgument,
                    e,
                    rec.route_epoch,
                    st.node_id,
                    st.owner_addr.clone(),
                );
                lane.apply_pending_reloads();
                return err_resp;
            }
        };
        pending_refcounts.insert(key.clone(), updated);
        let val = updated.to_le_bytes().to_vec();
        let _ = shard.db.engine.stage_system_put(0, key, val);
        let _ = shard.db.engine.stage_system_put(
            SYS_META_CF_ID,
            sys_ob_key(source_shard_id, entry.outbox_seq),
            ob_val,
        );
        pending_applied.push(AppliedOutboxRecord {
            _source_shard_id: source_shard_id,
            _outbox_seq: entry.outbox_seq,
            _op_kind: entry.op_kind,
            _target_hash: entry.target_hash,
            _delta: entry.delta,
        });
        watermark = entry.outbox_seq;
        applied_count = applied_count.saturating_add(1);
        staged_any = true;
    }
    let mut committed_frames = 0u64;
    let mut new_committed_seq = None;
    let evicted_count =
        (shard.outbox_applied.len() + pending_applied.len()).saturating_sub(MAX_OUTBOX_APPLIED);
    if staged_any {
        // Stage deletes for any oldest `ob/` keys that will be evicted when
        // rotating past MAX_OUTBOX_APPLIED so SYS_META_CF_ID stays bounded.
        let mut to_evict_from_existing = evicted_count.min(shard.outbox_applied.len());
        for rec_old in shard.outbox_applied.iter().take(to_evict_from_existing) {
            let _ = shard.db.engine.stage_system_delete(
                SYS_META_CF_ID,
                sys_ob_key(rec_old._source_shard_id, rec_old._outbox_seq),
            );
        }
        let _ = shard.db.engine.stage_system_put(
            SYS_META_CF_ID,
            sys_wm_key(source_shard_id),
            watermark.to_be_bytes().to_vec(),
        );
        let next_lsn = base_committed_seq.max(shard.next_lsn).saturating_add(1);
        let _ = shard.db.engine.stage_system_put(
            SYS_META_CF_ID,
            SYS_KEY_NEXT_LSN.to_vec(),
            next_lsn.to_be_bytes().to_vec(),
        );
        shard
            .db
            .engine
            .set_pending_commit_meta_with_kind(0, applied_count, RESP_EXEC);
        shard.db.engine.set_pending_flags(FLAG_HAS_OUTBOX_ROWS);
        if let Err(e) = shard.db.engine.commit() {
            let _ = shard.db.engine.rollback();
            shard.lock.release();
            let err_resp = rpc_err(
                ErrorCode::IoError,
                e.to_string(),
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            );
            lane.apply_pending_reloads();
            return err_resp;
        }
        // Only mutate in-memory outbox state after durable commit succeeds.
        while to_evict_from_existing > 0 {
            let _ = shard.outbox_applied.pop_front();
            to_evict_from_existing -= 1;
        }
        for r in pending_applied {
            if shard.outbox_applied.len() >= MAX_OUTBOX_APPLIED {
                let _ = shard.outbox_applied.pop_front();
            }
            shard.outbox_applied.push_back(r);
        }
        shard.outbox_watermarks.insert(source_shard_id, watermark);
        shard.next_lsn = shard.next_lsn.max(next_lsn);
        shard.dirty = true;
        committed_frames = shard.wal_sink.take_frames_committed();
        new_committed_seq = Some(next_lsn);
    } else {
        let _ = shard.db.engine.rollback();
    }
    shard.lock.release();
    for _ in 0..committed_frames {
        st.metrics.inc_counter(M_CTR_WAL_COMMITS);
    }
    if let Some(next_lsn) = new_committed_seq {
        st.committed_seq = st.committed_seq.max(next_lsn);
        let _ = st.bg_tx.push(BgJob::DrainOutbox {
            source_shard_id,
            target_shard_id,
        });
    }
    st.logger.debug(
        st.cached_ts_us,
        TAG_OUTBOX,
        0,
        target_shard_id,
        applied_count as i64,
        0,
        "outbox batch applied",
    );
    lane.apply_pending_reloads();
    RpcResponse::OutboxApply {
        applied_count,
        last_seq: watermark,
    }
}

pub(super) fn handle_query_outbox(lane: &LaneState, shard_id: u64, limit: u32) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    let rec = match st.check_shard_epoch(shard_id, 0, false) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let shard = match st.ensure_shard_open(shard_id, rec.group_id) {
        Ok(s) => s,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    let (pending_count, max_outbox_seq) = match shard
        .db
        .query_rows("SELECT COUNT(*), COALESCE(MAX(outbox_seq), 0) FROM morze_ref_outbox")
    {
        Ok(rows) if !rows.is_empty() && rows[0].len() >= 2 => {
            let cnt = match &rows[0][0] {
                Value::Numeric(turso_core::Numeric::Integer(i)) => (*i).max(0) as u64,
                _ => 0,
            };
            let max_seq = match &rows[0][1] {
                Value::Numeric(turso_core::Numeric::Integer(i)) => (*i).max(0) as u64,
                _ => 0,
            };
            (cnt, max_seq)
        }
        _ => (0, 0),
    };
    let cap = if limit == 0 {
        MAX_WATERMARKS
    } else {
        (limit as usize).min(MAX_WATERMARKS)
    };
    let watermarks: Vec<OutboxWatermark> = shard
        .outbox_watermarks
        .iter()
        .take(cap)
        .map(|(&source_shard_id, &applied_seq)| OutboxWatermark {
            source_shard_id,
            applied_seq,
        })
        .collect();
    RpcResponse::QueryOutbox {
        pending_count,
        max_outbox_seq,
        watermarks,
    }
}

pub(super) fn handle_temp_pin(
    lane: &LaneState,
    target_hash: Vec<u8>,
    ttl_ms: u64,
    _request_id: u64,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    let now = now_ms();
    let effective_ttl = if ttl_ms == 0 {
        DEFAULT_TEMP_PIN_TTL_MS
    } else {
        ttl_ms
    }
    .min(MAX_TEMP_PIN_TTL_MS);
    let expires_at_ms = now.saturating_add(effective_ttl);
    // Lock-free handoff to background worker which exclusively owns TempPinTable.
    // Wait for the background worker to record and persist the pin before ACKing.
    let (reply_tx, reply_rx) = std::sync::mpsc::sync_channel(1);
    if st
        .bg_tx
        .push(BgJob::TempPin {
            target_hash,
            ttl_ms: effective_ttl,
            expires_at_ms,
            reply: Some(reply_tx),
        })
        .is_err()
    {
        return rpc_err(
            ErrorCode::Overloaded,
            "background temp-pin ring full",
            st.shard_zero.latest_route_epoch(),
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    let timeout = Duration::from_millis(st.reply_timeout_ms.max(100));
    match reply_rx.recv_timeout(timeout) {
        Ok(Ok(confirmed_expires_at_ms)) => RpcResponse::TempPin {
            expires_at_ms: confirmed_expires_at_ms,
        },
        Ok(Err(e)) => {
            let code = if e.starts_with("overloaded:") {
                ErrorCode::Overloaded
            } else {
                ErrorCode::IoError
            };
            rpc_err(
                code,
                e,
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            )
        }
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => rpc_err(
            ErrorCode::IoError,
            "background temp-pin persistence timed out",
            st.shard_zero.latest_route_epoch(),
            st.node_id,
            st.owner_addr.clone(),
        ),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => rpc_err(
            ErrorCode::IoError,
            "background worker disconnected before temp-pin ack",
            st.shard_zero.latest_route_epoch(),
            st.node_id,
            st.owner_addr.clone(),
        ),
    }
}

pub(super) fn handle_sync_routes(
    lane: &LaneState,
    since_route_epoch: u64,
    limit: u32,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    let (routes, latest_route_epoch, has_more) = st.shard_zero.sync_routes(since_route_epoch, limit);
    let table_groups = st.shard_zero.table_groups_info();
    RpcResponse::SyncRoutes {
        routes,
        latest_route_epoch,
        has_more,
        table_groups,
    }
}

pub(super) fn handle_health(lane: &LaneState) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    let shard_count = st.shard_zero.all_shard_ids().len() as u32;
    let uptime_ms = st.started_at.elapsed().as_millis() as u64;
    let status = if st.lease_status.is_valid() {
        "ok".to_string()
    } else {
        "lease_lost".to_string()
    };
    RpcResponse::Health {
        node_id: st.node_id,
        shard_count,
        uptime_ms,
        status,
    }
}
