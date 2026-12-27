//! SQL RPC handlers (`Exec`, `ExecBatch`, `Query`) for [`LaneState`].

use morzedb_proto::{
    BatchStmt, BatchStmtResult, ErrorCode, RpcResponse, MAX_BATCH_STMTS, MAX_ROWS_PER_PAGE,
};
use morzedb_sql::{parse_statements, MorzeStmt};
use morzedb_turso_lsm::{TableBinding, RESP_EXEC, RESP_EXEC_BATCH};
use turso_core::RowStorageEngine;

use super::shard::DedupeOutcome;
use super::sql_helpers::{
    classify_sql, decode_query_cursor, encode_query_cursor, execute_query_bounded,
    execute_step_bounded, SqlKind,
};
use super::{LaneState, CTR_DEDUPE_HITS, CTR_EXEC_COMMITS, CTR_QUERIES};

pub(super) enum IndexDdl {
    Create { name: String, table: String },
    Drop { name: String },
}

fn unquote_ident(tok: &str) -> String {
    let t = tok.trim();
    if t.len() >= 2
        && ((t.starts_with('"') && t.ends_with('"'))
            || (t.starts_with('`') && t.ends_with('`'))
            || (t.starts_with('[') && t.ends_with(']')))
    {
        t[1..t.len() - 1].to_string()
    } else {
        t.to_string()
    }
}

pub(super) fn parse_index_ddl(sql: &str) -> Option<IndexDdl> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let mut parts = trimmed.split_whitespace();
    let first = parts.next()?;
    if first.eq_ignore_ascii_case("CREATE") {
        let mut tok = parts.next()?;
        if tok.eq_ignore_ascii_case("UNIQUE") {
            tok = parts.next()?;
        }
        if !tok.eq_ignore_ascii_case("INDEX") {
            return None;
        }
        let mut idx_tok = parts.next()?;
        if idx_tok.eq_ignore_ascii_case("IF") {
            if !parts.next()?.eq_ignore_ascii_case("NOT")
                || !parts.next()?.eq_ignore_ascii_case("EXISTS")
            {
                return None;
            }
            idx_tok = parts.next()?;
        }
        if !parts.next()?.eq_ignore_ascii_case("ON") {
            return None;
        }
        let raw_tbl = parts.next()?;
        let tbl_part = raw_tbl.split('(').next().unwrap_or(raw_tbl);
        Some(IndexDdl::Create {
            name: unquote_ident(idx_tok),
            table: unquote_ident(tbl_part),
        })
    } else if first.eq_ignore_ascii_case("DROP") {
        if !parts.next()?.eq_ignore_ascii_case("INDEX") {
            return None;
        }
        let mut idx_tok = parts.next()?;
        if idx_tok.eq_ignore_ascii_case("IF") {
            if !parts.next()?.eq_ignore_ascii_case("EXISTS") {
                return None;
            }
            idx_tok = parts.next()?;
        }
        Some(IndexDdl::Drop {
            name: unquote_ident(idx_tok),
        })
    } else {
        None
    }
}

pub(super) fn prepare_index_ddl_binding_on(
    catalog: &morzedb_sql::Catalog,
    sql: &str,
) -> Option<(IndexDdl, Option<(String, String, TableBinding)>)> {
    let parsed = parse_index_ddl(sql)?;
    let info = match &parsed {
        IndexDdl::Create { name, table } => catalog.find_table(table).and_then(|(group, meta)| {
            let index_id = meta
                .local_indexes
                .iter()
                .find(|i| i.name.eq_ignore_ascii_case(name))
                .map(|i| i.index_id)
                .or_else(|| catalog.peek_next_cf_object_id(group, meta.cf_id).ok())?;
            Some((
                group.to_string(),
                meta.name.clone(),
                super::open::index_table_binding(meta.cf_id, index_id),
            ))
        }),
        IndexDdl::Drop { .. } => None,
    };
    Some((parsed, info))
}

pub(super) fn prepare_index_ddl_binding(
    shard: &super::shard::OpenShard,
    sql: &str,
) -> Option<(IndexDdl, Option<(String, String, TableBinding)>)> {
    prepare_index_ddl_binding_on(&shard.catalog, sql)
}

pub(super) fn apply_index_ddl_catalog_on(
    catalog: &mut morzedb_sql::Catalog,
    parsed: IndexDdl,
    info: Option<(String, String, TableBinding)>,
    sql: &str,
) -> Result<(), String> {
    match parsed {
        IndexDdl::Create { name, .. } => {
            if let Some((group, table, _)) = info {
                let exists = catalog
                    .find_table(&table)
                    .is_some_and(|(_, m)| {
                        m.local_indexes
                            .iter()
                            .any(|i| i.name.eq_ignore_ascii_case(&name))
                    });
                if !exists {
                    catalog
                        .add_local_index_ddl(&group, &table, &name, Vec::new(), sql.to_string())
                        .map_err(|e| e.to_string())?;
                }
            }
        }
        IndexDdl::Drop { name } => {
            catalog.drop_local_index(&name);
        }
    }
    Ok(())
}

pub(super) fn apply_index_ddl_catalog(
    shard: &mut super::shard::OpenShard,
    parsed: IndexDdl,
    info: Option<(String, String, TableBinding)>,
    sql: &str,
) -> Result<(), String> {
    apply_index_ddl_catalog_on(&mut shard.catalog, parsed, info, sql)
}

pub(super) fn truncate_table_in_tx(
    shard: &mut super::shard::OpenShard,
    table_name: &str,
) -> Result<(), String> {
    let rows = shard
        .db
        .query_rows(
            "SELECT type, tbl_name, rootpage FROM sqlite_schema \
             WHERE rootpage IS NOT NULL AND rootpage > 1",
        )
        .map_err(|e| format!("failed to inspect sqlite_schema for TRUNCATE TABLE: {e}"))?;

    let mut root_pages: Vec<i64> = Vec::new();
    let mut saw_table = false;
    for row in rows {
        if row.len() < 3 {
            continue;
        }
        let obj_type = match &row[0] {
            turso_core::Value::Text(s) => s.as_str(),
            _ => continue,
        };
        let tbl_name = match &row[1] {
            turso_core::Value::Text(s) => s.as_str(),
            _ => continue,
        };
        let root_page = match &row[2] {
            turso_core::Value::Numeric(turso_core::Numeric::Integer(rp)) => *rp,
            _ => continue,
        };
        if !tbl_name.eq_ignore_ascii_case(table_name) {
            continue;
        }
        match obj_type {
            "table" => {
                saw_table = true;
                root_pages.push(root_page);
            }
            "index" => {
                root_pages.push(root_page);
            }
            _ => {}
        }
    }

    if !saw_table {
        return Err(format!("unknown table '{table_name}'"));
    }

    for rp in &root_pages {
        shard.db.engine.clear_table(*rp).map_err(|e| e.to_string())?;
    }
    if root_pages.len() == 1 {
        if let Some((group, meta)) = shard.catalog.find_table(table_name) {
            if meta.cf_id != 0 && !shard.catalog.is_cf_inlined(group, meta.cf_id) {
                shard.mark_uncommitted_dropped_cf(meta.cf_id);
            }
        }
    }
    Ok(())
}

fn exec_morze_stmts_in_tx(
    shard: &mut super::shard::OpenShard,
    stmts: &[MorzeStmt],
    max_vm_steps: Option<u64>,
    params_for_single: Option<&[morzedb_proto::SqlValue]>,
) -> Result<(u64, i64, Vec<BatchStmtResult>), String> {
    let mut total_rows = 0u64;
    let mut last_rowid = 0i64;
    let mut results = Vec::with_capacity(stmts.len());

    for (idx, stmt) in stmts.iter().enumerate() {
        match stmt {
            MorzeStmt::CreateTableGroup(_)
            | MorzeStmt::CreateTable(_)
            | MorzeStmt::DropTable(_)
            | MorzeStmt::TruncateTable(_) => {
                return Err(
                    "DDL statements are not permitted in Exec/ExecBatch; use the Ddl RPC"
                        .to_string(),
                );
            }
            MorzeStmt::SplitAt(_) => {
                return Err("SPLIT AT must be executed via Split RPC".to_string());
            }
            MorzeStmt::CompactShard(_) => {
                return Err("COMPACT SHARD must be executed via Compact RPC".to_string());
            }
            MorzeStmt::Sql(s) => {
                let params = if idx == 0 && stmts.len() == 1 {
                    params_for_single.unwrap_or(&[])
                } else {
                    &[]
                };
                let (changes, rowid, _, _) =
                    execute_step_bounded(&shard.db, s, params, MAX_ROWS_PER_PAGE, max_vm_steps)?;
                total_rows = total_rows.saturating_add(changes);
                last_rowid = rowid;
                results.push(BatchStmtResult {
                    rows_affected: changes,
                    last_insert_rowid: rowid,
                });
            }
        }
    }

    Ok((total_rows, last_rowid, results))
}

/// Single admission gate enforcing that `Exec`, `ExecBatch`, and `TxStep`
/// accept only DML/read SQL statements. DDL, transaction control, and forbidden
/// statements are rejected with [`ErrorCode::InvalidArgument`].
pub(crate) fn validate_dml_only_stmts(
    stmts: &[MorzeStmt],
    allow_multi: bool,
) -> Result<(), (ErrorCode, String)> {
    if stmts.is_empty() {
        return Err((
            ErrorCode::InvalidArgument,
            "empty SQL statement".to_string(),
        ));
    }
    if !allow_multi && stmts.len() > 1 {
        return Err((
            ErrorCode::InvalidArgument,
            "multiple SQL statements are not permitted".to_string(),
        ));
    }
    for stmt in stmts {
        match stmt {
            MorzeStmt::CreateTableGroup(_)
            | MorzeStmt::CreateTable(_)
            | MorzeStmt::DropTable(_)
            | MorzeStmt::TruncateTable(_) => {
                return Err((
                    ErrorCode::InvalidArgument,
                    "DDL statements are not permitted in Exec/ExecBatch/TxStep; use the Ddl RPC"
                        .to_string(),
                ));
            }
            MorzeStmt::SplitAt(_) => {
                return Err((
                    ErrorCode::InvalidArgument,
                    "SPLIT AT is not permitted in Exec/ExecBatch/TxStep; use the Split RPC"
                        .to_string(),
                ));
            }
            MorzeStmt::CompactShard(_) => {
                return Err((
                    ErrorCode::InvalidArgument,
                    "COMPACT SHARD is not permitted in Exec/ExecBatch/TxStep; use the Compact RPC"
                        .to_string(),
                ));
            }
            MorzeStmt::Sql(s) => match classify_sql(s) {
                Ok(SqlKind::Ddl) => {
                    return Err((
                        ErrorCode::InvalidArgument,
                        "DDL statements are not permitted in Exec/ExecBatch/TxStep; use the Ddl RPC"
                            .to_string(),
                    ));
                }
                Ok(SqlKind::TxControl) => {
                    return Err((
                        ErrorCode::InvalidArgument,
                        "transaction control SQL is not permitted; use TxBegin/TxStep/TxCommit/TxRollback RPCs"
                            .to_string(),
                    ));
                }
                Ok(SqlKind::Forbidden) => {
                    return Err((
                        ErrorCode::InvalidArgument,
                        "forbidden SQL statement".to_string(),
                    ));
                }
                Ok(SqlKind::MultiStmt) if !allow_multi => {
                    return Err((
                        ErrorCode::InvalidArgument,
                        "multiple SQL statements are not permitted".to_string(),
                    ));
                }
                Ok(_) => {}
                Err(e) => return Err((ErrorCode::InvalidArgument, e)),
            },
        }
    }
    Ok(())
}

pub(crate) fn check_route_epoch(
    shard_epoch: u64,
    req_epoch: u64,
    node_id: u64,
    owner_addr: &str,
) -> Result<(), RpcResponse> {
    if req_epoch != 0 && req_epoch != shard_epoch {
        return Err(RpcResponse::Error(morzedb_proto::RpcErrorPayload {
            code: ErrorCode::StaleEpoch,
            message: format!("stale route_epoch {req_epoch}, current {shard_epoch}"),
            latest_route_epoch: shard_epoch,
            owner_node_id: node_id,
            owner_addr: owner_addr.to_string(),
        }));
    }
    Ok(())
}

impl LaneState {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn handle_exec(
        &mut self,
        shard_id: u64,
        route_epoch: u64,
        client_instance_id: u64,
        request_id: u64,
        sql: &str,
        params: &[morzedb_proto::SqlValue],
        now_ms: u64,
    ) -> RpcResponse {
        if let Err(err) = self.ensure_shard_open(shard_id, now_ms) {
            return RpcResponse::Error(err);
        }
        let _ = self.reap_shard_if_expired(shard_id, now_ms);
        let owner_addr = self.owner_addr.as_str();
        let node_id = self.node_id;
        let max_vm_steps = self.cfg.max_vm_steps;
        let memtable_backpressured = self.is_memtable_backpressured();
        let wal_sink = self.wal_sinks.get(&shard_id).cloned();

        let (resp, should_refresh, rollback_snap) = {
            let Some(shard) = self.shards.get_mut(shard_id) else {
                return self.err_response(ErrorCode::IoError, format!("shard {shard_id} missing"));
            };
            if let Err(r) = check_route_epoch(shard.route_epoch, route_epoch, node_id, &owner_addr) {
                return r;
            }
            match shard.dedupe.get(client_instance_id, request_id) {
                Some(DedupeOutcome::Exec {
                    rows_affected,
                    last_insert_rowid,
                }) => {
                    if let Some(m) = self.metrics.as_mut() {
                        m.inc_counter_id(CTR_DEDUPE_HITS);
                    }
                    return RpcResponse::Exec {
                        rows_affected: *rows_affected,
                        last_insert_rowid: *last_insert_rowid,
                    };
                }
                Some(_) => {
                    return self.err_response(
                        ErrorCode::InvalidArgument,
                        "idempotency key already used for a different RPC operation".to_string(),
                    );
                }
                None => {}
            }
            if shard.pending_evict {
                return self.err_response(
                    ErrorCode::NotOwner,
                    format!("shard {shard_id} is being evicted"),
                );
            }
            if shard.splitting {
                return self.err_response(
                    ErrorCode::ShardSplitting,
                    format!("shard {shard_id} is splitting"),
                );
            }
            if let Some(reason) = shard.wal_poisoned.clone() {
                return self.err_response(
                    ErrorCode::IoError,
                    format!("shard {shard_id} WAL poisoned: {reason}"),
                );
            }
            if shard.lock.is_held(now_ms) {
                return self.err_response(
                    ErrorCode::Overloaded,
                    format!("shard {shard_id} is locked by an active transaction"),
                );
            }
            if shard
                .db
                .engine
                .with_lsm(|lsm| {
                    lsm.is_l0_backpressured(0)
                        || lsm
                            .manifest()
                            .extra_cfs
                            .keys()
                            .any(|&cf| lsm.is_l0_backpressured(cf))
                })
                .unwrap_or(false)
            {
                return self.err_response(
                    ErrorCode::Overloaded,
                    "L0 backpressure threshold exceeded".to_string(),
                );
            }
            if memtable_backpressured {
                return self.err_response(
                    ErrorCode::Overloaded,
                    "lane memtable budget exceeded; flush in progress".to_string(),
                );
            }

            let stmts = match parse_statements(sql) {
                Ok(s) => s,
                Err(e) => {
                    return self.err_response(ErrorCode::InvalidArgument, e.to_string());
                }
            };
            if let Err((code, msg)) = validate_dml_only_stmts(&stmts, true) {
                return self.err_response(code, msg);
            }
            if !params.is_empty() && stmts.len() > 1 {
                return self.err_response(
                    ErrorCode::InvalidArgument,
                    "positional parameters are only supported for single-statement Exec"
                        .to_string(),
                );
            }

            let snap = shard.snapshot_exec_state();
            if let Err(e) = shard.db.execute("BEGIN") {
                return self.err_response(ErrorCode::SqlError, format!("BEGIN failed: {e}"));
            }

            let exec_res = exec_morze_stmts_in_tx(
                shard,
                &stmts,
                max_vm_steps,
                if params.is_empty() { None } else { Some(params) },
            );

            match exec_res {
                Ok((rows_affected, last_insert_rowid, _)) => {
                    shard.db.engine.set_pending_commit_meta_with_kind(
                        client_instance_id,
                        request_id,
                        rows_affected,
                        RESP_EXEC,
                    );
                    if let Err(e) = shard.db.execute("COMMIT").and_then(|()| shard.db.engine.commit()) {
                        (
                            RpcResponse::Error(morzedb_proto::RpcErrorPayload {
                                code: ErrorCode::SqlError,
                                message: format!("COMMIT failed: {e}"),
                                latest_route_epoch: shard.route_epoch,
                                owner_node_id: node_id,
                                owner_addr: owner_addr.to_string(),
                            }),
                            true,
                            Some(snap),
                        )
                    } else {
                        if let Ok(next_seq) = shard.db.engine.next_tx_seq() {
                            shard.next_tx_seq = next_seq;
                        }
                        if let Some(ws) = wal_sink {
                            shard.wal_seg_seq = shard.wal_seg_seq.max(ws.last_seg_seq());
                        }
                        shard.dirty = true;
                        shard.dedupe.insert(
                            client_instance_id,
                            request_id,
                            DedupeOutcome::Exec {
                                rows_affected,
                                last_insert_rowid,
                            },
                        );
                        let _ = shard.apply_pending_reload(now_ms);
                        (
                            RpcResponse::Exec {
                                rows_affected,
                                last_insert_rowid,
                            },
                            true,
                            None,
                        )
                    }
                }
                Err(err_msg) => (
                    RpcResponse::Error(morzedb_proto::RpcErrorPayload {
                        code: ErrorCode::SqlError,
                        message: err_msg,
                        latest_route_epoch: shard.route_epoch,
                        owner_node_id: node_id,
                        owner_addr: owner_addr.to_string(),
                    }),
                    true,
                    Some(snap),
                ),
            }
        };

        if let Some(snap) = rollback_snap {
            if self.rollback_shard_with_snap_or_evict(shard_id, now_ms, true, Some(snap), true) {
                if let Some(shard) = self.shards.get_mut(shard_id) {
                    let _ = shard.apply_pending_reload(now_ms);
                }
            }
        }

        if should_refresh {
            self.shards.refresh_shard_memtable_bytes(shard_id);
        }
        if matches!(resp, RpcResponse::Exec { .. }) {
            if let Some(m) = self.metrics.as_mut() {
                m.inc_counter_id(CTR_EXEC_COMMITS);
            }
        }
        resp
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn handle_exec_batch(
        &mut self,
        shard_id: u64,
        route_epoch: u64,
        client_instance_id: u64,
        request_id: u64,
        statements: &[BatchStmt],
        now_ms: u64,
    ) -> RpcResponse {
        if statements.is_empty() {
            return self.err_response(
                ErrorCode::InvalidArgument,
                "ExecBatch requires at least one statement".to_string(),
            );
        }
        if statements.len() > MAX_BATCH_STMTS {
            return self.err_response(
                ErrorCode::InvalidArgument,
                format!(
                    "ExecBatch statement count {} exceeds max {MAX_BATCH_STMTS}",
                    statements.len()
                ),
            );
        }
        let mut parsed_stmts = Vec::with_capacity(statements.len());
        for stmt in statements {
            let parsed = match parse_statements(&stmt.sql) {
                Ok(s) => s,
                Err(e) => return self.err_response(ErrorCode::InvalidArgument, e.to_string()),
            };
            if let Err((code, msg)) = validate_dml_only_stmts(&parsed, false) {
                return self.err_response(code, msg);
            }
            parsed_stmts.push(parsed);
        }

        if let Err(err) = self.ensure_shard_open(shard_id, now_ms) {
            return RpcResponse::Error(err);
        }
        let _ = self.reap_shard_if_expired(shard_id, now_ms);
        let owner_addr = self.owner_addr.as_str();
        let node_id = self.node_id;
        let max_vm_steps = self.cfg.max_vm_steps;
        let memtable_backpressured = self.is_memtable_backpressured();
        let wal_sink = self.wal_sinks.get(&shard_id).cloned();

        let (resp, rollback_snap) = {
            let Some(shard) = self.shards.get_mut(shard_id) else {
                return self.err_response(ErrorCode::IoError, format!("shard {shard_id} missing"));
            };
            if let Err(r) = check_route_epoch(shard.route_epoch, route_epoch, node_id, &owner_addr) {
                return r;
            }
            match shard.dedupe.get(client_instance_id, request_id) {
                Some(DedupeOutcome::ExecBatch { results, tx_seq }) => {
                    if let Some(m) = self.metrics.as_mut() {
                        m.inc_counter_id(CTR_DEDUPE_HITS);
                    }
                    return RpcResponse::ExecBatch {
                        results: results.clone(),
                        tx_seq: *tx_seq,
                    };
                }
                Some(_) => {
                    return self.err_response(
                        ErrorCode::InvalidArgument,
                        "idempotency key already used for a different RPC operation".to_string(),
                    );
                }
                None => {}
            }
            if shard.pending_evict {
                return self.err_response(
                    ErrorCode::NotOwner,
                    format!("shard {shard_id} is being evicted"),
                );
            }
            if shard.splitting {
                return self.err_response(
                    ErrorCode::ShardSplitting,
                    format!("shard {shard_id} is splitting"),
                );
            }
            if let Some(reason) = shard.wal_poisoned.clone() {
                return self.err_response(
                    ErrorCode::IoError,
                    format!("shard {shard_id} WAL poisoned: {reason}"),
                );
            }
            if shard.lock.is_held(now_ms) {
                return self.err_response(
                    ErrorCode::Overloaded,
                    format!("shard {shard_id} is locked by an active transaction"),
                );
            }
            if shard
                .db
                .engine
                .with_lsm(|lsm| {
                    lsm.is_l0_backpressured(0)
                        || lsm
                            .manifest()
                            .extra_cfs
                            .keys()
                            .any(|&cf| lsm.is_l0_backpressured(cf))
                })
                .unwrap_or(false)
            {
                return self.err_response(
                    ErrorCode::Overloaded,
                    "L0 backpressure threshold exceeded".to_string(),
                );
            }
            if memtable_backpressured {
                return self.err_response(
                    ErrorCode::Overloaded,
                    "lane memtable budget exceeded; flush in progress".to_string(),
                );
            }

            let snap = shard.snapshot_exec_state();
            if let Err(e) = shard.db.execute("BEGIN") {
                return self.err_response(ErrorCode::SqlError, format!("BEGIN failed: {e}"));
            }

            let mut results = Vec::with_capacity(statements.len());
            let mut total_rows = 0u64;
            let mut err_out: Option<String> = None;

            for (item, parsed) in statements.iter().zip(parsed_stmts.iter()) {
                match exec_morze_stmts_in_tx(
                    shard,
                    parsed,
                    max_vm_steps,
                    if item.params.is_empty() {
                        None
                    } else {
                        Some(&item.params)
                    },
                ) {
                    Ok((rows, _, mut stmt_res)) => {
                        total_rows = total_rows.saturating_add(rows);
                        results.append(&mut stmt_res);
                    }
                    Err(e) => {
                        err_out = Some(e);
                        break;
                    }
                }
            }

            if let Some(err_msg) = err_out {
                (
                    RpcResponse::Error(morzedb_proto::RpcErrorPayload {
                        code: ErrorCode::SqlError,
                        message: err_msg,
                        latest_route_epoch: shard.route_epoch,
                        owner_node_id: node_id,
                        owner_addr: owner_addr.to_string(),
                    }),
                    Some(snap),
                )
            } else {
                shard.db.engine.set_pending_commit_meta_with_kind(
                    client_instance_id,
                    request_id,
                    total_rows,
                    RESP_EXEC_BATCH,
                );
                if let Err(e) = shard.db.execute("COMMIT").and_then(|()| shard.db.engine.commit()) {
                    (
                        RpcResponse::Error(morzedb_proto::RpcErrorPayload {
                            code: ErrorCode::SqlError,
                            message: format!("COMMIT failed: {e}"),
                            latest_route_epoch: shard.route_epoch,
                            owner_node_id: node_id,
                            owner_addr: owner_addr.to_string(),
                        }),
                        Some(snap),
                    )
                } else {
                    let committed_seq = shard
                        .db
                        .engine
                        .next_tx_seq()
                        .map(|n| {
                            shard.next_tx_seq = n;
                            n.saturating_sub(1)
                        })
                        .unwrap_or(shard.next_tx_seq);
                    if let Some(ws) = wal_sink {
                        shard.wal_seg_seq = shard.wal_seg_seq.max(ws.last_seg_seq());
                    }
                    shard.dirty = true;
                    shard.dedupe.insert(
                        client_instance_id,
                        request_id,
                        DedupeOutcome::ExecBatch {
                            results: results.clone(),
                            tx_seq: committed_seq,
                        },
                    );
                    let _ = shard.apply_pending_reload(now_ms);
                    (
                        RpcResponse::ExecBatch {
                            results,
                            tx_seq: committed_seq,
                        },
                        None,
                    )
                }
            }
        };

        if let Some(snap) = rollback_snap {
            if self.rollback_shard_with_snap_or_evict(shard_id, now_ms, true, Some(snap), true) {
                if let Some(shard) = self.shards.get_mut(shard_id) {
                    let _ = shard.apply_pending_reload(now_ms);
                }
            }
        }

        self.shards.refresh_shard_memtable_bytes(shard_id);
        if matches!(resp, RpcResponse::ExecBatch { .. }) {
            if let Some(m) = self.metrics.as_mut() {
                m.inc_counter_id(CTR_EXEC_COMMITS);
            }
        }
        resp
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn handle_query(
        &mut self,
        shard_id: u64,
        route_epoch: u64,
        sql: &str,
        params: &[morzedb_proto::SqlValue],
        limit: u32,
        cursor: &[u8],
        now_ms: u64,
    ) -> RpcResponse {
        match classify_sql(sql) {
            Ok(SqlKind::ReadOnly) => {}
            Ok(other) => {
                return self.err_response(
                    ErrorCode::InvalidArgument,
                    format!("Query only permits read-only SELECT/VALUES statements (got {other:?})"),
                );
            }
            Err(e) => {
                return self.err_response(ErrorCode::InvalidArgument, e);
            }
        }
        let offset = match decode_query_cursor(cursor).and_then(|o| {
            usize::try_from(o).map_err(|_| "query cursor offset overflow".to_string())
        }) {
            Ok(o) => o,
            Err(e) => return self.err_response(ErrorCode::InvalidArgument, e),
        };
        if let Err(err) = self.ensure_shard_open(shard_id, now_ms) {
            return RpcResponse::Error(err);
        }
        let _ = self.reap_shard_if_expired(shard_id, now_ms);
        let owner_addr = self.owner_addr.as_str();
        let node_id = self.node_id;
        let max_vm_steps = self.cfg.max_vm_steps;
        let page_limit = if limit == 0 {
            MAX_ROWS_PER_PAGE
        } else {
            (limit as usize).min(MAX_ROWS_PER_PAGE)
        };

        let Some(shard) = self.shards.get_mut(shard_id) else {
            return self.err_response(ErrorCode::IoError, format!("shard {shard_id} missing"));
        };
        if let Err(r) = check_route_epoch(shard.route_epoch, route_epoch, node_id, &owner_addr) {
            return r;
        }
        if shard.pending_evict {
            return self.err_response(
                ErrorCode::NotOwner,
                format!("shard {shard_id} is being evicted"),
            );
        }
        if shard.splitting {
            return self.err_response(
                ErrorCode::ShardSplitting,
                format!("shard {shard_id} is splitting"),
            );
        }
        if let Some(reason) = shard.wal_poisoned.clone() {
            return self.err_response(
                ErrorCode::IoError,
                format!("shard {shard_id} WAL poisoned: {reason}"),
            );
        }
        if shard.lock.is_held(now_ms) {
            return self.err_response(
                ErrorCode::Overloaded,
                format!("shard {shard_id} is locked by an active transaction"),
            );
        }
        match execute_query_bounded(&shard.db, sql, params, page_limit, offset, max_vm_steps) {
            Ok((columns, rows, has_more)) => {
                let next_cursor = if has_more {
                    encode_query_cursor(offset.saturating_add(rows.len()) as u64)
                } else {
                    Vec::new()
                };
                if let Some(m) = self.metrics.as_mut() {
                    m.inc_counter_id(CTR_QUERIES);
                }
                RpcResponse::Query {
                    columns,
                    rows,
                    next_cursor,
                    has_more,
                }
            }
            Err(e) => self.err_response(ErrorCode::SqlError, e),
        }
    }
}
