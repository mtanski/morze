//! SQL & interactive transaction RPC handlers (`Exec`, `ExecBatch`, `Query`,
//! `TxBegin`, `TxStep`, `TxCommit`, `TxRollback`) and bound statement execution.

use std::num::NonZero;
use std::time::Instant;

use morzedb_proto::{
    BatchStmt, BatchStmtResult, ErrorCode, RpcResponse, SavepointOp, SqlRow, SqlValue,
    MAX_BATCH_STMTS, MAX_ROWS_PER_PAGE,
};
use morzedb_sql::catalog::TablePlacement;
use morzedb_sql::ddl::{parse_statements, MorzeStmt};
use morzedb_turso_lsm::wal::{FLAG_HAS_OUTBOX_ROWS, RESP_EXEC, RESP_EXEC_BATCH, RESP_TX_COMMIT};
use morzedb_turso_lsm::{set_max_vm_steps, LaneDbHandle};
use turso_core::{RowStorageEngine, Value};

use crate::cluster::now_ms;

use super::shard::{sync_table_bindings, sys_ddl_key, PreparedStmtCache, ShardState, SYS_KEY_NEXT_LSN};
use super::sql_helpers::{
    contains_ascii_ci, has_mutating_statement, has_top_level_tx_control, is_likely_ddl,
    is_schema_ddl, is_single_statement, quote_ident, render_sql_with_params,
    validate_savepoint_name,
};
use super::{
    rpc_err, LaneState, M_CTR_EXEC, M_CTR_QUERY, M_CTR_STMT_CACHE_HITS, M_CTR_STMT_CACHE_MISSES,
    M_CTR_WAL_COMMITS, SYS_META_CF_ID,
};

pub(super) fn handle_exec(
    lane: &LaneState,
    _fiber_id: u64,
    shard_id: u64,
    route_epoch: u64,
    request_id: u64,
    sql: String,
    params: Vec<SqlValue>,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    st.metrics.inc_counter(M_CTR_EXEC);
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    let rec = match st.check_shard_epoch(shard_id, route_epoch, true) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let max_vm_steps = st.max_vm_steps;
    let base_committed_seq = st.committed_seq;
    let t0 = Instant::now();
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
    if let Some(cached) = shard.dedupe.get(request_id) {
        return cached;
    }
    if !shard.lock.try_acquire() {
        return rpc_err(
            ErrorCode::Overloaded,
            format!("shard {shard_id} locked by active transaction"),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }

    if has_top_level_tx_control(&sql) {
        shard.lock.release();
        let err_resp = rpc_err(
            ErrorCode::SqlError,
            "explicit transaction control statements (BEGIN/COMMIT/ROLLBACK/END) are not allowed in Exec",
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
        lane.apply_pending_reloads();
        return err_resp;
    }

    let prev_ddl_len = shard.ddl_log.len();
    let prev_next_ddl_seq = shard.next_ddl_seq;
    let prev_approx = shard.approx_bytes;
    let may_mutate_schema = contains_ascii_ci(&sql, b"create")
        || contains_ascii_ci(&sql, b"alter")
        || contains_ascii_ci(&sql, b"drop");
    let prev_dropped_cfs = may_mutate_schema.then(|| shard.uncommitted_dropped_cfs.clone());
    let prev_uncommitted_ssts = may_mutate_schema.then(|| shard.uncommitted_ssts.clone());
    let prev_catalog = may_mutate_schema.then(|| shard.catalog.clone());
    let has_outbox = contains_ascii_ci(&sql, b"morze_ref_outbox");
    let tx_seq = base_committed_seq.max(shard.next_lsn);
    let _ = shard.db.engine.set_next_tx_seq(tx_seq);
    shard
        .db
        .engine
        .set_pending_commit_meta_with_kind(request_id, 0, RESP_EXEC);
    if has_outbox {
        shard.db.engine.set_pending_flags(FLAG_HAS_OUTBOX_ROWS);
    }

    if let Err(e) = shard.db.execute("BEGIN") {
        shard.lock.release();
        let err_resp = rpc_err(
            ErrorCode::SqlError,
            format!("BEGIN failed: {e}"),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
        lane.apply_pending_reloads();
        return err_resp;
    }
    let exec_res = exec_sql_on_shard_bound(shard, &sql, &params, false, max_vm_steps);
    let (cache_hits, cache_misses) = shard.stmt_cache.drain_metric_deltas();
    let elapsed_us = t0.elapsed().as_micros() as u64;
    let (resp, committed_frames, new_committed_seq) = match exec_res {
        Ok((rows_affected, last_insert_rowid)) => {
            let next_lsn = tx_seq.saturating_add(1);
            let _ = shard.db.engine.stage_system_put(
                SYS_META_CF_ID,
                SYS_KEY_NEXT_LSN.to_vec(),
                next_lsn.to_be_bytes().to_vec(),
            );
            shard
                .db
                .engine
                .set_pending_commit_meta_with_kind(request_id, rows_affected, RESP_EXEC);
            if has_outbox {
                shard.db.engine.set_pending_flags(FLAG_HAS_OUTBOX_ROWS);
            }
            if let Err(e) = shard.db.execute("COMMIT") {
                let _ = shard.db.execute("ROLLBACK");
                let _ = shard.db.engine.rollback();
                shard.ddl_log.truncate(prev_ddl_len);
                shard.next_ddl_seq = prev_next_ddl_seq;
                shard.approx_bytes = prev_approx;
                if let Some(prev) = prev_dropped_cfs {
                    shard.uncommitted_dropped_cfs = prev;
                }
                if let Some(prev) = prev_uncommitted_ssts {
                    shard.uncommitted_ssts = prev;
                }
                if let Some(prev) = prev_catalog {
                    shard.catalog = prev;
                }
                shard.lock.release();
                let msg = e.to_string();
                let code = if msg.contains("wal") || msg.contains("append") || msg.contains("sealed")
                {
                    ErrorCode::IoError
                } else {
                    ErrorCode::SqlError
                };
                let err_resp = rpc_err(
                    code,
                    msg,
                    rec.route_epoch,
                    st.node_id,
                    st.owner_addr.clone(),
                );
                st.maybe_log_slow_query(request_id, shard_id, elapsed_us, "exec");
                lane.apply_pending_reloads();
                return err_resp;
            }
            let committed_frames = shard.wal_sink.take_frames_committed();
            shard.next_lsn = shard.next_lsn.max(next_lsn);
            shard.dirty = true;
            shard.lock.release();
            let r = RpcResponse::Exec {
                rows_affected,
                last_insert_rowid,
            };
            shard.dedupe.insert(request_id, r.clone());
            (r, committed_frames, Some(next_lsn))
        }
        Err(e) => {
            let _ = shard.db.execute("ROLLBACK");
            let _ = shard.db.engine.rollback();
            shard.ddl_log.truncate(prev_ddl_len);
            shard.next_ddl_seq = prev_next_ddl_seq;
            shard.approx_bytes = prev_approx;
            if let Some(prev) = prev_dropped_cfs {
                shard.uncommitted_dropped_cfs = prev;
            }
            if let Some(prev) = prev_uncommitted_ssts {
                shard.uncommitted_ssts = prev;
            }
            if let Some(prev) = prev_catalog {
                shard.catalog = prev;
            }
            shard.lock.release();
            (
                rpc_err(
                    ErrorCode::SqlError,
                    e,
                    rec.route_epoch,
                    st.node_id,
                    st.owner_addr.clone(),
                ),
                0,
                None,
            )
        }
    };
    st.maybe_log_slow_query(request_id, shard_id, elapsed_us, "exec");
    for _ in 0..cache_hits {
        st.metrics.inc_counter(M_CTR_STMT_CACHE_HITS);
    }
    for _ in 0..cache_misses {
        st.metrics.inc_counter(M_CTR_STMT_CACHE_MISSES);
    }
    for _ in 0..committed_frames {
        st.metrics.inc_counter(M_CTR_WAL_COMMITS);
    }
    if let Some(next_lsn) = new_committed_seq {
        st.committed_seq = st.committed_seq.max(next_lsn);
        lane.apply_pending_reloads();
        let st = unsafe { lane.get_mut() };
        st.maybe_hint_bg(shard_id);
    } else {
        lane.apply_pending_reloads();
    }
    resp
}

pub(super) fn handle_exec_batch(
    lane: &LaneState,
    _fiber_id: u64,
    shard_id: u64,
    route_epoch: u64,
    request_id: u64,
    statements: Vec<BatchStmt>,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    st.metrics.inc_counter(M_CTR_EXEC);
    if statements.len() > MAX_BATCH_STMTS {
        return rpc_err(
            ErrorCode::InvalidArgument,
            format!(
                "batch size {} exceeds max {MAX_BATCH_STMTS}",
                statements.len()
            ),
            st.shard_zero.latest_route_epoch(),
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    let rec = match st.check_shard_epoch(shard_id, route_epoch, true) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    let max_vm_steps = st.max_vm_steps;
    let base_committed_seq = st.committed_seq;
    let t0 = Instant::now();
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
    if let Some(cached) = shard.dedupe.get(request_id) {
        return cached;
    }
    if !shard.lock.try_acquire() {
        return rpc_err(
            ErrorCode::Overloaded,
            format!("shard {shard_id} locked by active transaction"),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }

    if let Err(e) = shard.db.execute("BEGIN") {
        shard.lock.release();
        let err_resp = rpc_err(
            ErrorCode::SqlError,
            e.to_string(),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
        lane.apply_pending_reloads();
        return err_resp;
    }

    let mut results = Vec::with_capacity(statements.len());
    let mut total_rows = 0u64;
    let mut has_outbox = false;

    for stmt in &statements {
        if has_top_level_tx_control(&stmt.sql) {
            let _ = shard.db.execute("ROLLBACK");
            let _ = shard.db.engine.rollback();
            shard.lock.release();
            let err_resp = rpc_err(
                ErrorCode::SqlError,
                "explicit transaction control statements (BEGIN/COMMIT/ROLLBACK/END) are not allowed in ExecBatch",
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            );
            lane.apply_pending_reloads();
            return err_resp;
        }
        if contains_ascii_ci(&stmt.sql, b"morze_ref_outbox") {
            has_outbox = true;
        }
        match execute_bound_cached(
            &shard.db,
            &mut shard.stmt_cache,
            &stmt.sql,
            &stmt.params,
            max_vm_steps,
        ) {
            Ok(()) => {
                total_rows = total_rows.saturating_add(1);
                results.push(BatchStmtResult {
                    rows_affected: 1,
                    last_insert_rowid: 0,
                });
            }
            Err(e) => {
                let (cache_hits, cache_misses) = shard.stmt_cache.drain_metric_deltas();
                let _ = shard.db.execute("ROLLBACK");
                let _ = shard.db.engine.rollback();
                shard.lock.release();
                for _ in 0..cache_hits {
                    st.metrics.inc_counter(M_CTR_STMT_CACHE_HITS);
                }
                for _ in 0..cache_misses {
                    st.metrics.inc_counter(M_CTR_STMT_CACHE_MISSES);
                }
                let err_resp = rpc_err(
                    ErrorCode::SqlError,
                    e,
                    rec.route_epoch,
                    st.node_id,
                    st.owner_addr.clone(),
                );
                lane.apply_pending_reloads();
                return err_resp;
            }
        }
    }
    let (cache_hits, cache_misses) = shard.stmt_cache.drain_metric_deltas();

    let elapsed_us = t0.elapsed().as_micros() as u64;
    let tx_seq = base_committed_seq.max(shard.next_lsn);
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
        .set_pending_commit_meta_with_kind(request_id, total_rows, RESP_EXEC_BATCH);
    if has_outbox {
        shard.db.engine.set_pending_flags(FLAG_HAS_OUTBOX_ROWS);
    }
    if let Err(e) = shard.db.execute("COMMIT") {
        let _ = shard.db.execute("ROLLBACK");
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
    let committed_frames = shard.wal_sink.take_frames_committed();
    shard.next_lsn = shard.next_lsn.max(next_lsn);
    shard.dirty = true;
    shard.lock.release();
    let resp = RpcResponse::ExecBatch { results, tx_seq };
    shard.dedupe.insert(request_id, resp.clone());
    st.maybe_log_slow_query(request_id, shard_id, elapsed_us, "exec_batch");
    for _ in 0..cache_hits {
        st.metrics.inc_counter(M_CTR_STMT_CACHE_HITS);
    }
    for _ in 0..cache_misses {
        st.metrics.inc_counter(M_CTR_STMT_CACHE_MISSES);
    }
    for _ in 0..committed_frames {
        st.metrics.inc_counter(M_CTR_WAL_COMMITS);
    }
    st.committed_seq = st.committed_seq.max(next_lsn);
    lane.apply_pending_reloads();
    let st = unsafe { lane.get_mut() };
    st.maybe_hint_bg(shard_id);
    resp
}

pub(super) fn handle_query(
    lane: &LaneState,
    shard_id: u64,
    route_epoch: u64,
    sql: String,
    params: Vec<SqlValue>,
    limit: u32,
    cursor: Vec<u8>,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    st.metrics.inc_counter(M_CTR_QUERY);
    let rec = match st.check_shard_epoch(shard_id, route_epoch, false) {
        Ok(r) => r,
        Err(resp) => return resp,
    };
    if has_mutating_statement(&sql) {
        return rpc_err(
            ErrorCode::SqlError,
            "mutating statements are not allowed in Query; use Exec",
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    if shard_id == 0 {
        if let Err(e) = st.sync_sys_table_groups_on_shard0() {
            return rpc_err(
                ErrorCode::IoError,
                e,
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    }
    let max_vm_steps = st.max_vm_steps;
    let t0 = Instant::now();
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
    let offset = decode_cursor_offset(&cursor);
    let page_limit = if limit == 0 {
        MAX_ROWS_PER_PAGE
    } else {
        (limit as usize).min(MAX_ROWS_PER_PAGE)
    };
    let res = query_bound_with_columns_cached(
        &shard.db,
        &mut shard.stmt_cache,
        &sql,
        &params,
        max_vm_steps,
    );
    let (cache_hits, cache_misses) = shard.stmt_cache.drain_metric_deltas();
    for _ in 0..cache_hits {
        st.metrics.inc_counter(M_CTR_STMT_CACHE_HITS);
    }
    for _ in 0..cache_misses {
        st.metrics.inc_counter(M_CTR_STMT_CACHE_MISSES);
    }
    let elapsed_us = t0.elapsed().as_micros() as u64;
    st.maybe_log_slow_query(0, shard_id, elapsed_us, "query");

    match res {
        Ok((columns, all_rows)) => {
            let total = all_rows.len();
            let start = offset.min(total);
            let end = start.saturating_add(page_limit).min(total);
            let has_more = end < total;
            let rows: Vec<SqlRow> = all_rows[start..end]
                .iter()
                .map(|r| SqlRow {
                    values: r.iter().map(turso_value_to_proto).collect(),
                })
                .collect();
            let next_cursor = if has_more {
                (end as u64).to_le_bytes().to_vec()
            } else {
                Vec::new()
            };
            RpcResponse::Query {
                columns,
                rows,
                next_cursor,
                has_more,
            }
        }
        Err(e) => rpc_err(
            ErrorCode::SqlError,
            e,
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        ),
    }
}

pub(super) fn handle_tx_begin(
    lane: &LaneState,
    _fiber_id: u64,
    shard_id: u64,
    route_epoch: u64,
    ttl_ms: u64,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    let rec = match st.check_shard_epoch(shard_id, route_epoch, true) {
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
    if !shard.lock.try_acquire() {
        return rpc_err(
            ErrorCode::Overloaded,
            format!("shard {shard_id} busy with another transaction"),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    if let Err(e) = shard.db.execute("BEGIN") {
        shard.lock.release();
        let err_resp = rpc_err(
            ErrorCode::SqlError,
            e.to_string(),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
        lane.apply_pending_reloads();
        return err_resp;
    }
    let (tx_id, expires_at_ms) = st.tx_table.begin(shard_id, ttl_ms, now_ms());
    RpcResponse::TxBegin {
        tx_id,
        expires_at_ms,
    }
}

pub(super) fn handle_tx_step(
    lane: &LaneState,
    shard_id: u64,
    tx_id: u64,
    sql: String,
    params: Vec<SqlValue>,
    savepoint_op: SavepointOp,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    let now = now_ms();
    let (sp_sql, undo_push) = {
        let Some(tx) = st.tx_table.entries.get_mut(&tx_id) else {
            return rpc_err(
                ErrorCode::TxExpired,
                format!("transaction {tx_id} not found or expired"),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
        };
        if tx.shard_id != shard_id {
            return rpc_err(
                ErrorCode::InvalidArgument,
                format!(
                    "transaction {tx_id} belongs to shard {}, not {shard_id}",
                    tx.shard_id
                ),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
        }
        if tx.expires_at_ms <= now {
            let expired_sid = tx.shard_id;
            st.tx_table.entries.remove(&tx_id);
            if let Some(shard) = st.open_shards.get_mut(expired_sid) {
                let _ = shard.db.execute("ROLLBACK");
                let _ = shard.db.engine.rollback();
                shard.lock.release();
            }
            let err_resp = rpc_err(
                ErrorCode::TxExpired,
                format!("transaction {tx_id} expired"),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
            lane.apply_pending_reloads();
            return err_resp;
        }

        let sp_sql = match savepoint_op {
            SavepointOp::None => None,
            SavepointOp::Begin(name) => {
                if let Err(msg) = validate_savepoint_name(&name) {
                    return rpc_err(
                        ErrorCode::InvalidArgument,
                        msg,
                        st.shard_zero.latest_route_epoch(),
                        st.node_id,
                        st.owner_addr.clone(),
                    );
                }
                let log_len = tx.redo_sql_log.len();
                tx.savepoints.push((name.clone(), log_len));
                Some(format!("SAVEPOINT {name}"))
            }
            SavepointOp::Release(name) => {
                if let Err(msg) = validate_savepoint_name(&name) {
                    return rpc_err(
                        ErrorCode::InvalidArgument,
                        msg,
                        st.shard_zero.latest_route_epoch(),
                        st.node_id,
                        st.owner_addr.clone(),
                    );
                }
                if let Some(pos) = tx.savepoints.iter().rposition(|(n, _)| n == &name) {
                    tx.savepoints.truncate(pos);
                }
                Some(format!("RELEASE SAVEPOINT {name}"))
            }
            SavepointOp::RollbackTo(name) => {
                if let Err(msg) = validate_savepoint_name(&name) {
                    return rpc_err(
                        ErrorCode::InvalidArgument,
                        msg,
                        st.shard_zero.latest_route_epoch(),
                        st.node_id,
                        st.owner_addr.clone(),
                    );
                }
                if let Some(pos) = tx.savepoints.iter().rposition(|(n, _)| n == &name) {
                    let log_len = tx.savepoints[pos].1;
                    tx.redo_sql_log.truncate(log_len);
                    tx.savepoints.truncate(pos + 1);
                }
                Some(format!("ROLLBACK TO SAVEPOINT {name}"))
            }
        };
        (sp_sql, tx_id)
    };

    let group_id = st
        .shard_zero
        .get_shard(shard_id)
        .map(|r| r.group_id)
        .unwrap_or(1);
    let max_vm_steps = st.max_vm_steps;
    let t0 = Instant::now();
    let shard = match st.ensure_shard_open(shard_id, group_id) {
        Ok(s) => s,
        Err(e) => {
            return rpc_err(
                ErrorCode::IoError,
                e,
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            )
        }
    };
    if let Some(s) = sp_sql {
        if let Err(e) = shard.db.execute(&s) {
            return rpc_err(
                ErrorCode::SqlError,
                e.to_string(),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    }

    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return RpcResponse::TxStep {
            rows_affected: 0,
            columns: Vec::new(),
            rows: Vec::new(),
        };
    }
    if has_top_level_tx_control(trimmed) {
        return rpc_err(
            ErrorCode::SqlError,
            "explicit transaction control statements (BEGIN/COMMIT/ROLLBACK/END) are not allowed in TxStep",
            st.shard_zero.latest_route_epoch(),
            st.node_id,
            st.owner_addr.clone(),
        );
    }

    let first_kw = trimmed.split_whitespace().next().unwrap_or("");
    if first_kw.eq_ignore_ascii_case("SELECT")
        || first_kw.eq_ignore_ascii_case("WITH")
        || first_kw.eq_ignore_ascii_case("PRAGMA")
    {
        let res = query_bound_with_columns_cached(
            &shard.db,
            &mut shard.stmt_cache,
            trimmed,
            &params,
            max_vm_steps,
        );
        let (cache_hits, cache_misses) = shard.stmt_cache.drain_metric_deltas();
        for _ in 0..cache_hits {
            st.metrics.inc_counter(M_CTR_STMT_CACHE_HITS);
        }
        for _ in 0..cache_misses {
            st.metrics.inc_counter(M_CTR_STMT_CACHE_MISSES);
        }
        let elapsed_us = t0.elapsed().as_micros() as u64;
        st.maybe_log_slow_query(0, shard_id, elapsed_us, "tx_step_query");
        match res {
            Ok((columns, raw_rows)) => {
                let rows = raw_rows
                    .iter()
                    .map(|r| SqlRow {
                        values: r.iter().map(turso_value_to_proto).collect(),
                    })
                    .collect();
                RpcResponse::TxStep {
                    rows_affected: 0,
                    columns,
                    rows,
                }
            }
            Err(e) => rpc_err(
                ErrorCode::SqlError,
                e,
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            ),
        }
    } else {
        let res = execute_bound_cached(
            &shard.db,
            &mut shard.stmt_cache,
            trimmed,
            &params,
            max_vm_steps,
        );
        let (cache_hits, cache_misses) = shard.stmt_cache.drain_metric_deltas();
        for _ in 0..cache_hits {
            st.metrics.inc_counter(M_CTR_STMT_CACHE_HITS);
        }
        for _ in 0..cache_misses {
            st.metrics.inc_counter(M_CTR_STMT_CACHE_MISSES);
        }
        let elapsed_us = t0.elapsed().as_micros() as u64;
        st.maybe_log_slow_query(0, shard_id, elapsed_us, "tx_step_exec");
        match res {
            Ok(()) => {
                if let Some(tx) = st.tx_table.entries.get_mut(&undo_push) {
                    tx.redo_sql_log
                        .push(render_sql_with_params(trimmed, &params));
                }
                RpcResponse::TxStep {
                    rows_affected: 1,
                    columns: Vec::new(),
                    rows: Vec::new(),
                }
            }
            Err(e) => rpc_err(
                ErrorCode::SqlError,
                e,
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            ),
        }
    }
}

pub(super) fn handle_tx_commit(
    lane: &LaneState,
    shard_id: u64,
    tx_id: u64,
    request_id: u64,
) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Err(resp) = st.check_lease_valid() {
        return resp;
    }
    let rec = match st.check_shard_epoch(shard_id, 0, true) {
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
    if let Some(cached) = shard.dedupe.get(request_id) {
        return cached;
    }
    if let Some(tx) = st.tx_table.entries.get(&tx_id) {
        if tx.shard_id != shard_id {
            return rpc_err(
                ErrorCode::InvalidArgument,
                format!(
                    "transaction {tx_id} belongs to shard {}, not {shard_id}",
                    tx.shard_id
                ),
                rec.route_epoch,
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    }
    let Some(tx) = st.tx_table.entries.remove(&tx_id) else {
        return rpc_err(
            ErrorCode::TxExpired,
            format!("transaction {tx_id} not found or expired"),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
    };
    if tx.expires_at_ms <= now_ms() {
        if let Some(shard) = st.open_shards.get_mut(tx.shard_id) {
            let _ = shard.db.execute("ROLLBACK");
            let _ = shard.db.engine.rollback();
            shard.lock.release();
        }
        let err_resp = rpc_err(
            ErrorCode::TxExpired,
            format!("transaction {tx_id} expired"),
            rec.route_epoch,
            st.node_id,
            st.owner_addr.clone(),
        );
        lane.apply_pending_reloads();
        return err_resp;
    }

    let seq = st.committed_seq.max(
        st.open_shards
            .shards
            .get(&shard_id)
            .map(|s| s.next_lsn)
            .unwrap_or(1),
    );
    let next_lsn = seq.saturating_add(1);
    let group_id = st
        .shard_zero
        .get_shard(shard_id)
        .map(|r| r.group_id)
        .unwrap_or(1);
    if let Err(e) = st.ensure_shard_open(shard_id, group_id) {
        return rpc_err(
            ErrorCode::IoError,
            e,
            st.shard_zero.latest_route_epoch(),
            st.node_id,
            st.owner_addr.clone(),
        );
    }
    let rows_affected = tx.redo_sql_log.len() as u64;
    let has_outbox = tx
        .redo_sql_log
        .iter()
        .any(|s| contains_ascii_ci(s, b"morze_ref_outbox"));
    let shard = st.open_shards.get_mut(shard_id).expect("shard open");
    let _ = shard.db.engine.set_next_tx_seq(seq);
    let _ = shard.db.engine.stage_system_put(
        SYS_META_CF_ID,
        SYS_KEY_NEXT_LSN.to_vec(),
        next_lsn.to_be_bytes().to_vec(),
    );
    shard
        .db
        .engine
        .set_pending_commit_meta_with_kind(request_id, rows_affected, RESP_TX_COMMIT);
    if has_outbox {
        shard.db.engine.set_pending_flags(FLAG_HAS_OUTBOX_ROWS);
    }
    let res = shard.db.execute("COMMIT");
    match res {
        Ok(()) => {
            let committed_frames = shard.wal_sink.take_frames_committed();
            for _ in 0..committed_frames {
                st.metrics.inc_counter(M_CTR_WAL_COMMITS);
            }
            shard.next_lsn = shard.next_lsn.max(next_lsn);
            shard.dirty = true;
            shard.lock.release();
            let resp = RpcResponse::TxCommit { committed_seq: seq };
            shard.dedupe.insert(request_id, resp.clone());
            st.committed_seq = st.committed_seq.max(next_lsn);
            lane.apply_pending_reloads();
            let st = unsafe { lane.get_mut() };
            st.maybe_hint_bg(shard_id);
            resp
        }
        Err(e) => {
            let _ = shard.db.execute("ROLLBACK");
            let _ = shard.db.engine.rollback();
            shard.lock.release();
            let err_resp = rpc_err(
                ErrorCode::IoError,
                e.to_string(),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
            lane.apply_pending_reloads();
            err_resp
        }
    }
}

pub(super) fn handle_tx_rollback(lane: &LaneState, shard_id: u64, tx_id: u64) -> RpcResponse {
    let st = unsafe { lane.get_mut() };
    if let Some(tx) = st.tx_table.entries.get(&tx_id) {
        if tx.shard_id != shard_id {
            return rpc_err(
                ErrorCode::InvalidArgument,
                format!(
                    "transaction {tx_id} belongs to shard {}, not {shard_id}",
                    tx.shard_id
                ),
                st.shard_zero.latest_route_epoch(),
                st.node_id,
                st.owner_addr.clone(),
            );
        }
    }
    let Some(tx) = st.tx_table.entries.remove(&tx_id) else {
        return RpcResponse::TxRollback;
    };
    if let Some(shard) = st.open_shards.get_mut(tx.shard_id) {
        let _ = shard.db.execute("ROLLBACK");
        let _ = shard.db.engine.rollback();
        shard.lock.release();
    }
    lane.apply_pending_reloads();
    RpcResponse::TxRollback
}

fn proto_value_to_turso(v: &SqlValue) -> Value {
    match v {
        SqlValue::Null => Value::Null,
        SqlValue::Int(i) => Value::from_i64(*i),
        SqlValue::Real(f) => {
            if f.is_finite() {
                Value::from_f64(*f)
            } else {
                Value::Null
            }
        }
        SqlValue::Text(s) => Value::from_text(s.clone()),
        SqlValue::Blob(b) => Value::Blob(b.clone()),
    }
}

fn execute_bound(
    db: &LaneDbHandle,
    sql: &str,
    params: &[SqlValue],
    max_vm_steps: Option<u64>,
) -> Result<(), String> {
    set_max_vm_steps(&db.conn, max_vm_steps);
    if params.is_empty() {
        return db.execute(sql).map_err(|e| e.to_string());
    }
    let mut stmt = db.conn.prepare(sql).map_err(|e| e.to_string())?;
    for (i, p) in params.iter().enumerate() {
        let idx = NonZero::new(i + 1).expect("1-indexed param");
        stmt.bind_at(idx, proto_value_to_turso(p))
            .map_err(|e| e.to_string())?;
    }
    stmt.run_ignore_rows().map_err(|e| e.to_string())
}

pub(super) fn execute_bound_cached(
    db: &LaneDbHandle,
    stmt_cache: &mut PreparedStmtCache,
    sql: &str,
    params: &[SqlValue],
    max_vm_steps: Option<u64>,
) -> Result<(), String> {
    set_max_vm_steps(&db.conn, max_vm_steps);
    if is_likely_ddl(sql) {
        stmt_cache.invalidate_all();
        let res = execute_bound(db, sql, params, max_vm_steps);
        stmt_cache.invalidate_all();
        return res;
    }
    if !is_single_statement(sql) {
        return execute_bound(db, sql, params, max_vm_steps);
    }
    let mut stmt = match stmt_cache.take(sql) {
        Some(mut cached) => {
            cached.clear_bindings();
            if cached.reset().is_ok() {
                cached
            } else {
                db.conn.prepare(sql).map_err(|e| e.to_string())?
            }
        }
        None => db.conn.prepare(sql).map_err(|e| e.to_string())?,
    };
    for (i, p) in params.iter().enumerate() {
        let idx = NonZero::new(i + 1).expect("1-indexed param");
        if let Err(e) = stmt.bind_at(idx, proto_value_to_turso(p)) {
            return Err(e.to_string());
        }
    }
    match stmt.run_ignore_rows() {
        Ok(()) => {
            stmt_cache.put(sql.to_owned(), stmt);
            Ok(())
        }
        Err(e) => {
            // Do not return a failing statement to the cache.
            stmt.reset_best_effort();
            Err(e.to_string())
        }
    }
}

fn query_bound_with_columns(
    db: &LaneDbHandle,
    sql: &str,
    params: &[SqlValue],
    max_vm_steps: Option<u64>,
) -> Result<(Vec<String>, Vec<Vec<Value>>), String> {
    set_max_vm_steps(&db.conn, max_vm_steps);
    if params.is_empty() {
        return db.query_rows_with_columns(sql).map_err(|e| e.to_string());
    }
    let mut stmt = db.conn.prepare(sql).map_err(|e| e.to_string())?;
    for (i, p) in params.iter().enumerate() {
        let idx = NonZero::new(i + 1).expect("1-indexed param");
        stmt.bind_at(idx, proto_value_to_turso(p))
            .map_err(|e| e.to_string())?;
    }
    let cols: Vec<String> = (0..stmt.num_columns())
        .map(|i| stmt.get_column_name(i).into_owned())
        .collect();
    let mut rows = Vec::new();
    stmt.run_with_row_callback(|row| {
        rows.push(row.get_values().cloned().collect());
        Ok(())
    })
    .map_err(|e| e.to_string())?;
    Ok((cols, rows))
}

fn query_bound_with_columns_cached(
    db: &LaneDbHandle,
    stmt_cache: &mut PreparedStmtCache,
    sql: &str,
    params: &[SqlValue],
    max_vm_steps: Option<u64>,
) -> Result<(Vec<String>, Vec<Vec<Value>>), String> {
    set_max_vm_steps(&db.conn, max_vm_steps);
    if is_likely_ddl(sql) {
        stmt_cache.invalidate_all();
        let res = query_bound_with_columns(db, sql, params, max_vm_steps);
        stmt_cache.invalidate_all();
        return res;
    }
    if !is_single_statement(sql) {
        return query_bound_with_columns(db, sql, params, max_vm_steps);
    }
    let mut stmt = match stmt_cache.take(sql) {
        Some(mut cached) => {
            cached.clear_bindings();
            if cached.reset().is_ok() {
                cached
            } else {
                db.conn.prepare(sql).map_err(|e| e.to_string())?
            }
        }
        None => db.conn.prepare(sql).map_err(|e| e.to_string())?,
    };
    for (i, p) in params.iter().enumerate() {
        let idx = NonZero::new(i + 1).expect("1-indexed param");
        if let Err(e) = stmt.bind_at(idx, proto_value_to_turso(p)) {
            return Err(e.to_string());
        }
    }
    let cols: Vec<String> = (0..stmt.num_columns())
        .map(|i| stmt.get_column_name(i).into_owned())
        .collect();
    let mut rows = Vec::new();
    match stmt.run_with_row_callback(|row| {
        rows.push(row.get_values().cloned().collect());
        Ok(())
    }) {
        Ok(()) => {
            stmt_cache.put(sql.to_owned(), stmt);
            Ok((cols, rows))
        }
        Err(e) => {
            // Do not return a failing statement to the cache.
            stmt.reset_best_effort();
            Err(e.to_string())
        }
    }
}

fn stage_ddl_entry(shard: &mut ShardState, ddl_sql: &str) {
    let seq = shard.alloc_ddl_seq();
    let _ = shard.db.engine.stage_system_put(
        SYS_META_CF_ID,
        sys_ddl_key(seq),
        ddl_sql.as_bytes().to_vec(),
    );
    shard.ddl_log.push((seq, ddl_sql.to_string()));
}

pub(super) fn exec_sql_on_shard_bound(
    shard: &mut ShardState,
    sql: &str,
    params: &[SqlValue],
    is_ddl: bool,
    max_vm_steps: Option<u64>,
) -> Result<(u64, i64), String> {
    // When parameters are supplied, execute directly with native binding (and stmt cache for DML).
    if !params.is_empty() {
        if is_ddl {
            shard.stmt_cache.invalidate_all();
            execute_bound(&shard.db, sql, params, max_vm_steps)?;
            shard.stmt_cache.invalidate_all();
            let replay = render_sql_with_params(sql, params);
            stage_ddl_entry(shard, &replay);
            let _ = sync_table_bindings(shard);
            return Ok((0, 0));
        }
        execute_bound_cached(
            &shard.db,
            &mut shard.stmt_cache,
            sql,
            params,
            max_vm_steps,
        )?;
        return Ok((1, 0));
    }

    let parsed = parse_statements(sql);
    match parsed {
        Ok(stmts) => {
            let mut rows_affected = 0u64;
            let mut schema_changed = false;
            for stmt in stmts {
                match stmt {
                    MorzeStmt::CreateTableGroup(g) => {
                        let _ = shard.catalog.create_table_group(&g.name, g.strategy);
                        stage_ddl_entry(shard, sql);
                    }
                    MorzeStmt::CreateTable(ct) => {
                        let mut trial_catalog = shard.catalog.clone();
                        trial_catalog
                            .create_table(&ct)
                            .map_err(|e| e.to_string())?;
                        execute_bound(&shard.db, &ct.normalized_sqlite_ddl, &[], max_vm_steps)?;
                        shard
                            .catalog
                            .create_table(&ct)
                            .map_err(|e| e.to_string())?;
                        stage_ddl_entry(shard, &ct.normalized_sqlite_ddl);
                        schema_changed = true;
                    }
                    MorzeStmt::DropTable(dt) => {
                        let qname = quote_ident(&dt.name);
                        let drop_sql = if dt.if_exists {
                            format!("DROP TABLE IF EXISTS {qname}")
                        } else {
                            format!("DROP TABLE {qname}")
                        };
                        let norm = dt.name.to_ascii_lowercase();
                        let meta_info = shard.catalog.find_table(&norm).map(|(g, m)| {
                            (
                                g.to_string(),
                                m.cf_id,
                                matches!(m.placement, TablePlacement::ColocatedCf { .. }),
                            )
                        });
                        if let Some((ref grp_name, _, _)) = meta_info {
                            let mut trial_catalog = shard.catalog.clone();
                            trial_catalog
                                .drop_table(grp_name, &norm)
                                .map_err(|e| e.to_string())?;
                        }
                        execute_bound(&shard.db, &drop_sql, &[], max_vm_steps)?;
                        if let Some((grp_name, cf_id, is_colocated)) = meta_info {
                            if is_colocated {
                                shard
                                    .db
                                    .engine
                                    .drop_cf_in_overlay(cf_id)
                                    .map_err(|e| e.to_string())?;
                                shard.uncommitted_dropped_cfs.insert(cf_id);
                                shard.uncommitted_ssts.retain(|(cid, _)| *cid != cf_id);
                            }
                            shard
                                .catalog
                                .drop_table(&grp_name, &norm)
                                .map_err(|e| e.to_string())?;
                        }
                        stage_ddl_entry(shard, &drop_sql);
                        schema_changed = true;
                    }
                    MorzeStmt::TruncateTable(tt) => {
                        let del = format!("DELETE FROM {}", quote_ident(&tt.name));
                        execute_bound(&shard.db, &del, &[], max_vm_steps)?;
                        rows_affected = rows_affected.saturating_add(1);
                    }
                    MorzeStmt::SplitAt(_) | MorzeStmt::CompactShard(_) => {}
                    MorzeStmt::Sql(s) => {
                        execute_bound(&shard.db, &s, &[], max_vm_steps)?;
                        if is_ddl {
                            stage_ddl_entry(shard, &s);
                            schema_changed = true;
                        } else {
                            rows_affected = rows_affected.saturating_add(1);
                            if is_likely_ddl(&s) {
                                if is_schema_ddl(&s) {
                                    stage_ddl_entry(shard, &s);
                                }
                                schema_changed = true;
                            }
                        }
                    }
                }
            }
            if schema_changed {
                shard.stmt_cache.invalidate_all();
                let _ = sync_table_bindings(shard);
            }
            Ok((rows_affected, 0))
        }
        Err(_) => {
            if is_ddl || is_likely_ddl(sql) {
                shard.stmt_cache.invalidate_all();
                execute_bound(&shard.db, sql, &[], max_vm_steps)?;
                shard.stmt_cache.invalidate_all();
                stage_ddl_entry(shard, sql);
                let _ = sync_table_bindings(shard);
                Ok((0, 0))
            } else {
                execute_bound_cached(
                    &shard.db,
                    &mut shard.stmt_cache,
                    sql,
                    &[],
                    max_vm_steps,
                )?;
                Ok((1, 0))
            }
        }
    }
}

fn decode_cursor_offset(cursor: &[u8]) -> usize {
    if cursor.len() >= 8 {
        u64::from_le_bytes(cursor[..8].try_into().unwrap()) as usize
    } else {
        0
    }
}

fn turso_value_to_proto(v: &Value) -> SqlValue {
    match v {
        Value::Null => SqlValue::Null,
        Value::Numeric(n) => match n {
            turso_core::Numeric::Integer(i) => SqlValue::Int(*i),
            turso_core::Numeric::Float(f) => SqlValue::Real(f64::from(*f)),
        },
        Value::Text(t) => SqlValue::Text(t.as_str().to_string()),
        Value::Blob(b) => SqlValue::Blob(b.to_vec()),
    }
}
