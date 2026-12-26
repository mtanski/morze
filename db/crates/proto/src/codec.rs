use capnp::message::{Builder, Reader};
use capnp::serialize;

use crate::morzedb_rpc_capnp::{
    batch_stmt, batch_stmt_result, outbox_entry, outbox_watermark, rpc_request, rpc_response,
    savepoint_op, shard_route_info, sql_row, sql_value, table_group_info,
    ErrorCode as CapnpErrorCode,
};
use crate::{
    BatchStmt, BatchStmtResult, ErrorCode, KvPair, OutboxEntry, OutboxWatermark, ProtoError,
    RequestEnvelope, RpcErrorPayload, RpcRequest, RpcResponse, SavepointOp, ShardRouteInfo, SqlRow,
    SqlValue, TableGroupInfo, MAX_AUTH_TOKEN_BYTES, MAX_BATCH_STMTS, MAX_COLUMNS, MAX_FRAME_BYTES,
    MAX_KEY_BYTES, MAX_OUTBOX_BATCH, MAX_PARAMS, MAX_PREFIXES_PER_SKIP_SCAN, MAX_ROUTES_PER_PAGE,
    MAX_ROWS_PER_PAGE, MAX_SQL_BYTES, MAX_TABLE_GROUPS, MAX_TEXT_FIELD_BYTES, MAX_VAL_BYTES,
    MAX_WATERMARKS, PROTOCOL_VERSION, READER_OPTIONS,
};

#[inline]
fn check_limit(field: &'static str, len: usize, max: usize) -> Result<(), ProtoError> {
    if len > max {
        return Err(ProtoError::LimitExceeded { field, len, max });
    }
    Ok(())
}

#[inline]
fn try_vec_with_capacity<T>(field: &'static str, len: usize, max: usize) -> Result<Vec<T>, ProtoError> {
    check_limit(field, len, max)?;
    let mut v = Vec::new();
    v.try_reserve_exact(len)
        .map_err(|_| ProtoError::OutOfMemory { field, count: len })?;
    Ok(v)
}

#[inline]
fn copy_bytes(field: &'static str, src: &[u8], max: usize) -> Result<Vec<u8>, ProtoError> {
    let mut out = try_vec_with_capacity(field, src.len(), max)?;
    out.extend_from_slice(src);
    Ok(out)
}

#[inline]
fn read_text(
    field: &'static str,
    reader: Result<capnp::text::Reader<'_>, capnp::Error>,
    max: usize,
) -> Result<String, ProtoError> {
    let r = reader?;
    let bytes = r.as_bytes();
    check_limit(field, bytes.len(), max)?;
    let s = r
        .to_str()
        .map_err(|source| ProtoError::InvalidUtf8 { field, source })?;
    let mut out = String::new();
    out.try_reserve_exact(s.len())
        .map_err(|_| ProtoError::OutOfMemory {
            field,
            count: s.len(),
        })?;
    out.push_str(s);
    Ok(out)
}

#[inline]
fn read_data(
    field: &'static str,
    reader: Result<&[u8], capnp::Error>,
    max: usize,
) -> Result<Vec<u8>, ProtoError> {
    let bytes = reader?;
    copy_bytes(field, bytes, max)
}

#[inline]
fn encode_error_code(code: ErrorCode) -> CapnpErrorCode {
    match code {
        ErrorCode::Ok => CapnpErrorCode::Ok,
        ErrorCode::StaleEpoch => CapnpErrorCode::StaleEpoch,
        ErrorCode::NotOwner => CapnpErrorCode::NotOwner,
        ErrorCode::LeaseLost => CapnpErrorCode::LeaseLost,
        ErrorCode::ShardSplitting => CapnpErrorCode::ShardSplitting,
        ErrorCode::TxExpired => CapnpErrorCode::TxExpired,
        ErrorCode::Overloaded => CapnpErrorCode::Overloaded,
        ErrorCode::InvalidArgument => CapnpErrorCode::InvalidArgument,
        ErrorCode::SqlError => CapnpErrorCode::SqlError,
        ErrorCode::IoError => CapnpErrorCode::IoError,
        ErrorCode::Unauthenticated => CapnpErrorCode::Unauthenticated,
        ErrorCode::PermissionDenied => CapnpErrorCode::PermissionDenied,
        ErrorCode::DataCorruption => CapnpErrorCode::DataCorruption,
    }
}

#[inline]
fn decode_error_code(raw: CapnpErrorCode) -> ErrorCode {
    match raw {
        CapnpErrorCode::Ok => ErrorCode::Ok,
        CapnpErrorCode::StaleEpoch => ErrorCode::StaleEpoch,
        CapnpErrorCode::NotOwner => ErrorCode::NotOwner,
        CapnpErrorCode::LeaseLost => ErrorCode::LeaseLost,
        CapnpErrorCode::ShardSplitting => ErrorCode::ShardSplitting,
        CapnpErrorCode::TxExpired => ErrorCode::TxExpired,
        CapnpErrorCode::Overloaded => ErrorCode::Overloaded,
        CapnpErrorCode::InvalidArgument => ErrorCode::InvalidArgument,
        CapnpErrorCode::SqlError => ErrorCode::SqlError,
        CapnpErrorCode::IoError => ErrorCode::IoError,
        CapnpErrorCode::Unauthenticated => ErrorCode::Unauthenticated,
        CapnpErrorCode::PermissionDenied => ErrorCode::PermissionDenied,
        CapnpErrorCode::DataCorruption => ErrorCode::DataCorruption,
    }
}

fn write_sql_value(mut dst: sql_value::Builder<'_>, val: &SqlValue) -> Result<(), ProtoError> {
    match val {
        SqlValue::Null => dst.set_null(()),
        SqlValue::Int(v) => dst.set_int(*v),
        SqlValue::Real(v) => dst.set_real(*v),
        SqlValue::Text(s) => {
            check_limit("sql_value.text", s.len(), MAX_VAL_BYTES)?;
            dst.set_text(s.as_str());
        }
        SqlValue::Blob(b) => {
            check_limit("sql_value.blob", b.len(), MAX_VAL_BYTES)?;
            dst.set_blob(b.as_slice());
        }
    }
    Ok(())
}

fn read_sql_value(src: sql_value::Reader<'_>) -> Result<SqlValue, ProtoError> {
    match src.which()? {
        sql_value::Null(()) => Ok(SqlValue::Null),
        sql_value::Int(v) => Ok(SqlValue::Int(v)),
        sql_value::Real(v) => Ok(SqlValue::Real(v)),
        sql_value::Text(r) => Ok(SqlValue::Text(read_text("sql_value.text", r, MAX_VAL_BYTES)?)),
        sql_value::Blob(r) => Ok(SqlValue::Blob(read_data("sql_value.blob", r, MAX_VAL_BYTES)?)),
    }
}

fn write_sql_params(
    mut dst: capnp::struct_list::Builder<'_, sql_value::Owned>,
    params: &[SqlValue],
) -> Result<(), ProtoError> {
    check_limit("params", params.len(), MAX_PARAMS)?;
    for (i, p) in params.iter().enumerate() {
        write_sql_value(dst.reborrow().get(i as u32), p)?;
    }
    Ok(())
}

fn read_sql_params(
    src: capnp::struct_list::Reader<'_, sql_value::Owned>,
) -> Result<Vec<SqlValue>, ProtoError> {
    let n = src.len() as usize;
    let mut out = try_vec_with_capacity("params", n, MAX_PARAMS)?;
    for i in 0..src.len() {
        out.push(read_sql_value(src.get(i))?);
    }
    Ok(out)
}

fn write_sql_rows(
    mut dst: capnp::struct_list::Builder<'_, sql_row::Owned>,
    rows: &[SqlRow],
) -> Result<(), ProtoError> {
    for (i, row) in rows.iter().enumerate() {
        check_limit("row.values", row.values.len(), MAX_COLUMNS)?;
        let mut r = dst.reborrow().get(i as u32);
        let mut vals = r.reborrow().init_values(row.values.len() as u32);
        for (j, v) in row.values.iter().enumerate() {
            write_sql_value(vals.reborrow().get(j as u32), v)?;
        }
    }
    Ok(())
}

fn read_sql_rows(
    src: capnp::struct_list::Reader<'_, sql_row::Owned>,
) -> Result<Vec<SqlRow>, ProtoError> {
    let n = src.len() as usize;
    let mut out = try_vec_with_capacity("rows", n, MAX_ROWS_PER_PAGE)?;
    for i in 0..src.len() {
        let vr = src.get(i).get_values()?;
        let vn = vr.len() as usize;
        let mut values = try_vec_with_capacity("row.values", vn, MAX_COLUMNS)?;
        for j in 0..vr.len() {
            values.push(read_sql_value(vr.get(j))?);
        }
        out.push(SqlRow { values });
    }
    Ok(out)
}

fn write_columns(
    mut dst: capnp::text_list::Builder<'_>,
    columns: &[String],
) -> Result<(), ProtoError> {
    for (i, col) in columns.iter().enumerate() {
        check_limit("column_name", col.len(), MAX_TEXT_FIELD_BYTES)?;
        dst.set(i as u32, col.as_str());
    }
    Ok(())
}

fn read_columns(src: capnp::text_list::Reader<'_>) -> Result<Vec<String>, ProtoError> {
    let n = src.len() as usize;
    let mut out = try_vec_with_capacity("columns", n, MAX_COLUMNS)?;
    for i in 0..src.len() {
        out.push(read_text("column_name", src.get(i), MAX_TEXT_FIELD_BYTES)?);
    }
    Ok(out)
}

fn write_savepoint_op(mut dst: savepoint_op::Builder<'_>, op: &SavepointOp) -> Result<(), ProtoError> {
    match op {
        SavepointOp::None => dst.set_none(()),
        SavepointOp::Begin(name) => {
            check_limit("savepoint.begin", name.len(), MAX_TEXT_FIELD_BYTES)?;
            dst.set_begin(name.as_str());
        }
        SavepointOp::Release(name) => {
            check_limit("savepoint.release", name.len(), MAX_TEXT_FIELD_BYTES)?;
            dst.set_release(name.as_str());
        }
        SavepointOp::RollbackTo(name) => {
            check_limit("savepoint.rollback_to", name.len(), MAX_TEXT_FIELD_BYTES)?;
            dst.set_rollback_to(name.as_str());
        }
    }
    Ok(())
}

fn read_savepoint_op(src: savepoint_op::Reader<'_>) -> Result<SavepointOp, ProtoError> {
    match src.which()? {
        savepoint_op::None(()) => Ok(SavepointOp::None),
        savepoint_op::Begin(r) => Ok(SavepointOp::Begin(read_text(
            "savepoint.begin",
            r,
            MAX_TEXT_FIELD_BYTES,
        )?)),
        savepoint_op::Release(r) => Ok(SavepointOp::Release(read_text(
            "savepoint.release",
            r,
            MAX_TEXT_FIELD_BYTES,
        )?)),
        savepoint_op::RollbackTo(r) => Ok(SavepointOp::RollbackTo(read_text(
            "savepoint.rollback_to",
            r,
            MAX_TEXT_FIELD_BYTES,
        )?)),
    }
}

fn write_outbox_entry(
    mut dst: outbox_entry::Builder<'_>,
    entry: &OutboxEntry,
) -> Result<(), ProtoError> {
    check_limit("outbox.op_kind", entry.op_kind.len(), MAX_TEXT_FIELD_BYTES)?;
    check_limit("outbox.target_hash", entry.target_hash.len(), MAX_KEY_BYTES)?;
    dst.set_outbox_seq(entry.outbox_seq);
    dst.set_op_kind(entry.op_kind.as_str());
    dst.set_target_hash(entry.target_hash.as_slice());
    dst.set_delta(entry.delta);
    Ok(())
}

fn read_outbox_entry(src: outbox_entry::Reader<'_>) -> Result<OutboxEntry, ProtoError> {
    Ok(OutboxEntry {
        outbox_seq: src.get_outbox_seq(),
        op_kind: read_text("outbox.op_kind", src.get_op_kind(), MAX_TEXT_FIELD_BYTES)?,
        target_hash: read_data("outbox.target_hash", src.get_target_hash(), MAX_KEY_BYTES)?,
        delta: src.get_delta(),
    })
}

fn write_route_info(
    mut dst: shard_route_info::Builder<'_>,
    info: &ShardRouteInfo,
) -> Result<(), ProtoError> {
    check_limit("route.low_key", info.low_key.len(), MAX_KEY_BYTES)?;
    check_limit("route.high_key", info.high_key.len(), MAX_KEY_BYTES)?;
    check_limit("route.owner_addr", info.owner_addr.len(), MAX_TEXT_FIELD_BYTES)?;
    check_limit("route.state", info.state.len(), MAX_TEXT_FIELD_BYTES)?;
    dst.set_shard_id(info.shard_id);
    dst.set_group_id(info.group_id);
    dst.set_low_key(info.low_key.as_slice());
    dst.set_high_key(info.high_key.as_slice());
    dst.set_owner_node_id(info.owner_node_id);
    dst.set_owner_addr(info.owner_addr.as_str());
    dst.set_host_lease_epoch(info.host_lease_epoch);
    dst.set_route_epoch(info.route_epoch);
    dst.set_size_bytes(info.size_bytes);
    dst.set_state(info.state.as_str());
    dst.set_owner_lane(info.owner_lane);
    Ok(())
}

fn read_route_info(src: shard_route_info::Reader<'_>) -> Result<ShardRouteInfo, ProtoError> {
    Ok(ShardRouteInfo {
        shard_id: src.get_shard_id(),
        group_id: src.get_group_id(),
        low_key: read_data("route.low_key", src.get_low_key(), MAX_KEY_BYTES)?,
        high_key: read_data("route.high_key", src.get_high_key(), MAX_KEY_BYTES)?,
        owner_node_id: src.get_owner_node_id(),
        owner_addr: read_text("route.owner_addr", src.get_owner_addr(), MAX_TEXT_FIELD_BYTES)?,
        host_lease_epoch: src.get_host_lease_epoch(),
        route_epoch: src.get_route_epoch(),
        size_bytes: src.get_size_bytes(),
        state: read_text("route.state", src.get_state(), MAX_TEXT_FIELD_BYTES)?,
        owner_lane: src.get_owner_lane(),
    })
}

fn write_table_group_info(
    mut dst: table_group_info::Builder<'_>,
    info: &TableGroupInfo,
) -> Result<(), ProtoError> {
    check_limit(
        "table_group.group_name",
        info.group_name.len(),
        MAX_TEXT_FIELD_BYTES,
    )?;
    check_limit(
        "table_group.shard_strategy",
        info.shard_strategy.len(),
        MAX_TEXT_FIELD_BYTES,
    )?;
    check_limit("table_group.ddl_sql", info.ddl_sql.len(), MAX_SQL_BYTES)?;
    dst.set_group_id(info.group_id);
    dst.set_group_name(info.group_name.as_str());
    dst.set_shard_strategy(info.shard_strategy.as_str());
    dst.set_schema_version(info.schema_version);
    dst.set_ddl_sql(info.ddl_sql.as_str());
    Ok(())
}

fn read_table_group_info(src: table_group_info::Reader<'_>) -> Result<TableGroupInfo, ProtoError> {
    Ok(TableGroupInfo {
        group_id: src.get_group_id(),
        group_name: read_text(
            "table_group.group_name",
            src.get_group_name(),
            MAX_TEXT_FIELD_BYTES,
        )?,
        shard_strategy: read_text(
            "table_group.shard_strategy",
            src.get_shard_strategy(),
            MAX_TEXT_FIELD_BYTES,
        )?,
        schema_version: src.get_schema_version(),
        ddl_sql: read_text("table_group.ddl_sql", src.get_ddl_sql(), MAX_SQL_BYTES)?,
    })
}

fn write_batch_stmt(mut dst: batch_stmt::Builder<'_>, stmt: &BatchStmt) -> Result<(), ProtoError> {
    check_limit("exec_batch.sql", stmt.sql.len(), MAX_SQL_BYTES)?;
    check_limit("exec_batch.params", stmt.params.len(), MAX_PARAMS)?;
    dst.set_sql(stmt.sql.as_str());
    write_sql_params(dst.init_params(stmt.params.len() as u32), &stmt.params)?;
    Ok(())
}

fn read_batch_stmt(src: batch_stmt::Reader<'_>) -> Result<BatchStmt, ProtoError> {
    Ok(BatchStmt {
        sql: read_text("exec_batch.sql", src.get_sql(), MAX_SQL_BYTES)?,
        params: read_sql_params(src.get_params()?)?,
    })
}

fn write_batch_stmt_result(mut dst: batch_stmt_result::Builder<'_>, res: &BatchStmtResult) {
    dst.set_rows_affected(res.rows_affected);
    dst.set_last_insert_rowid(res.last_insert_rowid);
}

fn read_batch_stmt_result(src: batch_stmt_result::Reader<'_>) -> BatchStmtResult {
    BatchStmtResult {
        rows_affected: src.get_rows_affected(),
        last_insert_rowid: src.get_last_insert_rowid(),
    }
}

fn write_outbox_watermark(mut dst: outbox_watermark::Builder<'_>, wm: &OutboxWatermark) {
    dst.set_source_shard_id(wm.source_shard_id);
    dst.set_applied_seq(wm.applied_seq);
}

fn read_outbox_watermark(src: outbox_watermark::Reader<'_>) -> OutboxWatermark {
    OutboxWatermark {
        source_shard_id: src.get_source_shard_id(),
        applied_seq: src.get_applied_seq(),
    }
}

fn finalize_message<T: capnp::message::Allocator>(msg: &Builder<T>) -> Result<Vec<u8>, ProtoError> {
    let words = serialize::compute_serialized_size_in_words(msg);
    let byte_len = words.saturating_mul(8);
    if byte_len > MAX_FRAME_BYTES {
        return Err(ProtoError::FrameTooLarge {
            len: byte_len,
            max: MAX_FRAME_BYTES,
        });
    }
    let mut out = Vec::new();
    out.try_reserve_exact(byte_len)
        .map_err(|_| ProtoError::OutOfMemory {
            field: "frame",
            count: byte_len,
        })?;
    serialize::write_message(&mut out, msg)?;
    if out.len() > MAX_FRAME_BYTES {
        return Err(ProtoError::FrameTooLarge {
            len: out.len(),
            max: MAX_FRAME_BYTES,
        });
    }
    Ok(out)
}

fn open_message<'a>(
    bytes: &'a [u8],
) -> Result<Reader<capnp::serialize::BufferSegments<&'a [u8]>>, ProtoError> {
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(ProtoError::FrameTooLarge {
            len: bytes.len(),
            max: MAX_FRAME_BYTES,
        });
    }
    let mut cursor = bytes;
    let reader = serialize::read_message_from_flat_slice(&mut cursor, READER_OPTIONS)?;
    if !cursor.is_empty() {
        return Err(ProtoError::TrailingBytes {
            trailing: cursor.len(),
        });
    }
    Ok(reader)
}

pub fn encode_request(req: &RpcRequest) -> Result<Vec<u8>, ProtoError> {
    let mut msg = Builder::new_default();
    let mut root = msg.init_root::<rpc_request::Builder<'_>>();
    root.set_protocol_version(PROTOCOL_VERSION);
    root.set_deadline_ms(0);
    write_rpc_request(root, req)?;
    finalize_message(&msg)
}

pub fn encode_request_envelope(env: &RequestEnvelope) -> Result<Vec<u8>, ProtoError> {
    check_limit(
        "envelope.auth_token",
        env.auth_token.len(),
        MAX_AUTH_TOKEN_BYTES,
    )?;
    let mut msg = Builder::new_default();
    let mut root = msg.init_root::<rpc_request::Builder<'_>>();
    root.set_protocol_version(env.protocol_version);
    root.set_deadline_ms(env.deadline_ms);
    if !env.auth_token.is_empty() {
        root.set_auth_token(env.auth_token.as_slice());
    }
    write_rpc_request(root, &env.request)?;
    finalize_message(&msg)
}

fn write_rpc_request(
    mut root: rpc_request::Builder<'_>,
    req: &RpcRequest,
) -> Result<(), ProtoError> {
    match req {
        RpcRequest::Exec {
            shard_id,
            route_epoch,
            request_id,
            sql,
            params,
        } => {
            check_limit("exec.sql", sql.len(), MAX_SQL_BYTES)?;
            check_limit("exec.params", params.len(), MAX_PARAMS)?;
            let mut b = root.init_exec();
            b.set_shard_id(*shard_id);
            b.set_route_epoch(*route_epoch);
            b.set_request_id(*request_id);
            b.set_sql(sql.as_str());
            write_sql_params(b.init_params(params.len() as u32), params)?;
        }
        RpcRequest::Query {
            shard_id,
            route_epoch,
            sql,
            params,
            limit,
            cursor,
        } => {
            check_limit("query.sql", sql.len(), MAX_SQL_BYTES)?;
            check_limit("query.params", params.len(), MAX_PARAMS)?;
            check_limit("query.cursor", cursor.len(), MAX_KEY_BYTES)?;
            let mut b = root.init_query();
            b.set_shard_id(*shard_id);
            b.set_route_epoch(*route_epoch);
            b.set_sql(sql.as_str());
            b.set_limit(*limit);
            b.set_cursor(cursor.as_slice());
            write_sql_params(b.init_params(params.len() as u32), params)?;
        }
        RpcRequest::TxBegin {
            shard_id,
            route_epoch,
            ttl_ms,
        } => {
            let mut b = root.init_tx_begin();
            b.set_shard_id(*shard_id);
            b.set_route_epoch(*route_epoch);
            b.set_ttl_ms(*ttl_ms);
        }
        RpcRequest::TxStep {
            shard_id,
            tx_id,
            sql,
            params,
            savepoint_op,
        } => {
            check_limit("tx_step.sql", sql.len(), MAX_SQL_BYTES)?;
            check_limit("tx_step.params", params.len(), MAX_PARAMS)?;
            let mut b = root.init_tx_step();
            b.set_shard_id(*shard_id);
            b.set_tx_id(*tx_id);
            b.set_sql(sql.as_str());
            write_savepoint_op(b.reborrow().init_savepoint_op(), savepoint_op)?;
            write_sql_params(b.init_params(params.len() as u32), params)?;
        }
        RpcRequest::TxCommit {
            shard_id,
            tx_id,
            request_id,
        } => {
            let mut b = root.init_tx_commit();
            b.set_shard_id(*shard_id);
            b.set_tx_id(*tx_id);
            b.set_request_id(*request_id);
        }
        RpcRequest::TxRollback { shard_id, tx_id } => {
            let mut b = root.init_tx_rollback();
            b.set_shard_id(*shard_id);
            b.set_tx_id(*tx_id);
        }
        RpcRequest::Ddl {
            group_name,
            ddl_sql,
            request_id,
        } => {
            check_limit("ddl.group_name", group_name.len(), MAX_TEXT_FIELD_BYTES)?;
            check_limit("ddl.ddl_sql", ddl_sql.len(), MAX_SQL_BYTES)?;
            let mut b = root.init_ddl();
            b.set_group_name(group_name.as_str());
            b.set_ddl_sql(ddl_sql.as_str());
            b.set_request_id(*request_id);
        }
        RpcRequest::Split {
            shard_id,
            split_key,
            request_id,
        } => {
            check_limit("split.split_key", split_key.len(), MAX_KEY_BYTES)?;
            let mut b = root.init_split();
            b.set_shard_id(*shard_id);
            b.set_split_key(split_key.as_slice());
            b.set_request_id(*request_id);
        }
        RpcRequest::Compact {
            shard_id,
            cf_id,
            force_rewrite_clamped,
            major,
        } => {
            let mut b = root.init_compact();
            b.set_shard_id(*shard_id);
            match cf_id {
                Some(id) => {
                    b.set_has_cf_id(true);
                    b.set_cf_id(*id);
                }
                None => {
                    b.set_has_cf_id(false);
                    b.set_cf_id(0);
                }
            }
            b.set_force_rewrite_clamped(*force_rewrite_clamped);
            b.set_major(*major);
        }
        RpcRequest::ScanRange {
            shard_id,
            route_epoch,
            cf_id,
            low_key,
            high_key,
            limit,
        } => {
            check_limit("scan_range.low_key", low_key.len(), MAX_KEY_BYTES)?;
            check_limit("scan_range.high_key", high_key.len(), MAX_KEY_BYTES)?;
            let mut b = root.init_scan_range();
            b.set_shard_id(*shard_id);
            b.set_route_epoch(*route_epoch);
            b.set_cf_id(*cf_id);
            b.set_low_key(low_key.as_slice());
            b.set_high_key(high_key.as_slice());
            b.set_limit(*limit);
        }
        RpcRequest::SkipScanPrefixes {
            shard_id,
            route_epoch,
            cf_id,
            prefix_len,
            start_key,
            limit,
        } => {
            check_limit("skip_scan.start_key", start_key.len(), MAX_KEY_BYTES)?;
            let mut b = root.init_skip_scan_prefixes();
            b.set_shard_id(*shard_id);
            b.set_route_epoch(*route_epoch);
            b.set_cf_id(*cf_id);
            b.set_prefix_len(*prefix_len);
            b.set_start_key(start_key.as_slice());
            b.set_limit(*limit);
        }
        RpcRequest::OutboxApply {
            target_shard_id,
            source_shard_id,
            entries,
        } => {
            check_limit("outbox.entries", entries.len(), MAX_OUTBOX_BATCH)?;
            let mut b = root.init_outbox_apply();
            b.set_target_shard_id(*target_shard_id);
            b.set_source_shard_id(*source_shard_id);
            let mut list = b.init_entries(entries.len() as u32);
            for (i, entry) in entries.iter().enumerate() {
                write_outbox_entry(list.reborrow().get(i as u32), entry)?;
            }
        }
        RpcRequest::TempPin {
            target_hash,
            ttl_ms,
            request_id,
        } => {
            check_limit("temp_pin.target_hash", target_hash.len(), MAX_KEY_BYTES)?;
            let mut b = root.init_temp_pin();
            b.set_target_hash(target_hash.as_slice());
            b.set_ttl_ms(*ttl_ms);
            b.set_request_id(*request_id);
        }
        RpcRequest::SyncRoutes {
            since_route_epoch,
            limit,
        } => {
            let mut b = root.init_sync_routes();
            b.set_since_route_epoch(*since_route_epoch);
            b.set_limit(*limit);
        }
        RpcRequest::Health => {
            root.set_health(());
        }
        RpcRequest::ExecBatch {
            shard_id,
            route_epoch,
            request_id,
            statements,
        } => {
            check_limit("exec_batch.statements", statements.len(), MAX_BATCH_STMTS)?;
            let mut b = root.init_exec_batch();
            b.set_shard_id(*shard_id);
            b.set_route_epoch(*route_epoch);
            b.set_request_id(*request_id);
            let mut list = b.init_statements(statements.len() as u32);
            for (i, stmt) in statements.iter().enumerate() {
                write_batch_stmt(list.reborrow().get(i as u32), stmt)?;
            }
        }
        RpcRequest::QueryOutbox { shard_id, limit } => {
            let mut b = root.init_query_outbox();
            b.set_shard_id(*shard_id);
            b.set_limit(*limit);
        }
        RpcRequest::Drain { timeout_ms } => {
            let mut b = root.init_drain();
            b.set_timeout_ms(*timeout_ms);
        }
    }
    Ok(())
}

pub fn decode_request(bytes: &[u8]) -> Result<RpcRequest, ProtoError> {
    Ok(decode_request_envelope(bytes)?.request)
}

pub fn decode_request_envelope(bytes: &[u8]) -> Result<RequestEnvelope, ProtoError> {
    let reader = open_message(bytes)?;
    let root = reader.get_root::<rpc_request::Reader<'_>>()?;
    let protocol_version = root.get_protocol_version();
    if protocol_version != 0 && protocol_version != PROTOCOL_VERSION {
        return Err(ProtoError::InvalidEncoding(format!(
            "unsupported protocol_version {protocol_version} (expected 0 or {PROTOCOL_VERSION})"
        )));
    }
    let deadline_ms = root.get_deadline_ms();
    let auth_token = if root.has_auth_token() {
        read_data(
            "envelope.auth_token",
            root.get_auth_token(),
            MAX_AUTH_TOKEN_BYTES,
        )?
    } else {
        Vec::new()
    };
    let request = read_rpc_request(root)?;
    Ok(RequestEnvelope {
        protocol_version,
        deadline_ms,
        auth_token,
        request,
    })
}

fn read_rpc_request(root: rpc_request::Reader<'_>) -> Result<RpcRequest, ProtoError> {
    match root.which()? {
        rpc_request::Exec(r) => {
            let r = r?;
            Ok(RpcRequest::Exec {
                shard_id: r.get_shard_id(),
                route_epoch: r.get_route_epoch(),
                request_id: r.get_request_id(),
                sql: read_text("exec.sql", r.get_sql(), MAX_SQL_BYTES)?,
                params: read_sql_params(r.get_params()?)?,
            })
        }
        rpc_request::Query(r) => {
            let r = r?;
            Ok(RpcRequest::Query {
                shard_id: r.get_shard_id(),
                route_epoch: r.get_route_epoch(),
                sql: read_text("query.sql", r.get_sql(), MAX_SQL_BYTES)?,
                params: read_sql_params(r.get_params()?)?,
                limit: r.get_limit(),
                cursor: read_data("query.cursor", r.get_cursor(), MAX_KEY_BYTES)?,
            })
        }
        rpc_request::TxBegin(r) => {
            let r = r?;
            Ok(RpcRequest::TxBegin {
                shard_id: r.get_shard_id(),
                route_epoch: r.get_route_epoch(),
                ttl_ms: r.get_ttl_ms(),
            })
        }
        rpc_request::TxStep(r) => {
            let r = r?;
            Ok(RpcRequest::TxStep {
                shard_id: r.get_shard_id(),
                tx_id: r.get_tx_id(),
                sql: read_text("tx_step.sql", r.get_sql(), MAX_SQL_BYTES)?,
                params: read_sql_params(r.get_params()?)?,
                savepoint_op: read_savepoint_op(r.get_savepoint_op()?)?,
            })
        }
        rpc_request::TxCommit(r) => {
            let r = r?;
            Ok(RpcRequest::TxCommit {
                shard_id: r.get_shard_id(),
                tx_id: r.get_tx_id(),
                request_id: r.get_request_id(),
            })
        }
        rpc_request::TxRollback(r) => {
            let r = r?;
            Ok(RpcRequest::TxRollback {
                shard_id: r.get_shard_id(),
                tx_id: r.get_tx_id(),
            })
        }
        rpc_request::Ddl(r) => {
            let r = r?;
            Ok(RpcRequest::Ddl {
                group_name: read_text("ddl.group_name", r.get_group_name(), MAX_TEXT_FIELD_BYTES)?,
                ddl_sql: read_text("ddl.ddl_sql", r.get_ddl_sql(), MAX_SQL_BYTES)?,
                request_id: r.get_request_id(),
            })
        }
        rpc_request::Split(r) => {
            let r = r?;
            Ok(RpcRequest::Split {
                shard_id: r.get_shard_id(),
                split_key: read_data("split.split_key", r.get_split_key(), MAX_KEY_BYTES)?,
                request_id: r.get_request_id(),
            })
        }
        rpc_request::Compact(r) => {
            let r = r?;
            let cf_id = if r.get_has_cf_id() {
                Some(r.get_cf_id())
            } else {
                None
            };
            Ok(RpcRequest::Compact {
                shard_id: r.get_shard_id(),
                cf_id,
                force_rewrite_clamped: r.get_force_rewrite_clamped(),
                major: r.get_major(),
            })
        }
        rpc_request::ScanRange(r) => {
            let r = r?;
            Ok(RpcRequest::ScanRange {
                shard_id: r.get_shard_id(),
                route_epoch: r.get_route_epoch(),
                cf_id: r.get_cf_id(),
                low_key: read_data("scan_range.low_key", r.get_low_key(), MAX_KEY_BYTES)?,
                high_key: read_data("scan_range.high_key", r.get_high_key(), MAX_KEY_BYTES)?,
                limit: r.get_limit(),
            })
        }
        rpc_request::SkipScanPrefixes(r) => {
            let r = r?;
            Ok(RpcRequest::SkipScanPrefixes {
                shard_id: r.get_shard_id(),
                route_epoch: r.get_route_epoch(),
                cf_id: r.get_cf_id(),
                prefix_len: r.get_prefix_len(),
                start_key: read_data("skip_scan.start_key", r.get_start_key(), MAX_KEY_BYTES)?,
                limit: r.get_limit(),
            })
        }
        rpc_request::OutboxApply(r) => {
            let r = r?;
            let list = r.get_entries()?;
            let mut entries = try_vec_with_capacity("outbox.entries", list.len() as usize, MAX_OUTBOX_BATCH)?;
            for i in 0..list.len() {
                entries.push(read_outbox_entry(list.get(i))?);
            }
            Ok(RpcRequest::OutboxApply {
                target_shard_id: r.get_target_shard_id(),
                source_shard_id: r.get_source_shard_id(),
                entries,
            })
        }
        rpc_request::TempPin(r) => {
            let r = r?;
            Ok(RpcRequest::TempPin {
                target_hash: read_data("temp_pin.target_hash", r.get_target_hash(), MAX_KEY_BYTES)?,
                ttl_ms: r.get_ttl_ms(),
                request_id: r.get_request_id(),
            })
        }
        rpc_request::SyncRoutes(r) => {
            let r = r?;
            Ok(RpcRequest::SyncRoutes {
                since_route_epoch: r.get_since_route_epoch(),
                limit: r.get_limit(),
            })
        }
        rpc_request::Health(()) => Ok(RpcRequest::Health),
        rpc_request::ExecBatch(r) => {
            let r = r?;
            let list = r.get_statements()?;
            let mut statements = try_vec_with_capacity(
                "exec_batch.statements",
                list.len() as usize,
                MAX_BATCH_STMTS,
            )?;
            for i in 0..list.len() {
                statements.push(read_batch_stmt(list.get(i))?);
            }
            Ok(RpcRequest::ExecBatch {
                shard_id: r.get_shard_id(),
                route_epoch: r.get_route_epoch(),
                request_id: r.get_request_id(),
                statements,
            })
        }
        rpc_request::QueryOutbox(r) => {
            let r = r?;
            Ok(RpcRequest::QueryOutbox {
                shard_id: r.get_shard_id(),
                limit: r.get_limit(),
            })
        }
        rpc_request::Drain(r) => {
            let r = r?;
            Ok(RpcRequest::Drain {
                timeout_ms: r.get_timeout_ms(),
            })
        }
    }
}

pub fn encode_response(resp: &RpcResponse) -> Result<Vec<u8>, ProtoError> {
    let mut msg = Builder::new_default();
    let mut root = msg.init_root::<rpc_response::Builder<'_>>();
    match resp {
        RpcResponse::Error(err) => {
            check_limit("error.message", err.message.len(), MAX_TEXT_FIELD_BYTES)?;
            check_limit("error.owner_addr", err.owner_addr.len(), MAX_TEXT_FIELD_BYTES)?;
            let mut b = root.init_error();
            b.set_code(encode_error_code(err.code));
            b.set_message(err.message.as_str());
            b.set_latest_route_epoch(err.latest_route_epoch);
            b.set_owner_node_id(err.owner_node_id);
            b.set_owner_addr(err.owner_addr.as_str());
        }
        RpcResponse::Exec {
            rows_affected,
            last_insert_rowid,
        } => {
            let mut b = root.init_exec();
            b.set_rows_affected(*rows_affected);
            b.set_last_insert_rowid(*last_insert_rowid);
        }
        RpcResponse::Query {
            columns,
            rows,
            next_cursor,
            has_more,
        } => {
            check_limit("query.columns", columns.len(), MAX_COLUMNS)?;
            check_limit("query.rows", rows.len(), MAX_ROWS_PER_PAGE)?;
            check_limit("query.next_cursor", next_cursor.len(), MAX_KEY_BYTES)?;
            let mut b = root.init_query();
            b.set_next_cursor(next_cursor.as_slice());
            b.set_has_more(*has_more);
            write_columns(b.reborrow().init_columns(columns.len() as u32), columns)?;
            write_sql_rows(b.init_rows(rows.len() as u32), rows)?;
        }
        RpcResponse::TxBegin {
            tx_id,
            expires_at_ms,
        } => {
            let mut b = root.init_tx_begin();
            b.set_tx_id(*tx_id);
            b.set_expires_at_ms(*expires_at_ms);
        }
        RpcResponse::TxStep {
            rows_affected,
            columns,
            rows,
        } => {
            check_limit("tx_step.columns", columns.len(), MAX_COLUMNS)?;
            check_limit("tx_step.rows", rows.len(), MAX_ROWS_PER_PAGE)?;
            let mut b = root.init_tx_step();
            b.set_rows_affected(*rows_affected);
            write_columns(b.reborrow().init_columns(columns.len() as u32), columns)?;
            write_sql_rows(b.init_rows(rows.len() as u32), rows)?;
        }
        RpcResponse::TxCommit { committed_seq } => {
            let mut b = root.init_tx_commit();
            b.set_committed_seq(*committed_seq);
        }
        RpcResponse::TxRollback => {
            root.set_tx_rollback(());
        }
        RpcResponse::Ddl { schema_version } => {
            let mut b = root.init_ddl();
            b.set_schema_version(*schema_version);
        }
        RpcResponse::Split {
            left_shard_id,
            right_shard_id,
            route_epoch,
        } => {
            let mut b = root.init_split();
            b.set_left_shard_id(*left_shard_id);
            b.set_right_shard_id(*right_shard_id);
            b.set_route_epoch(*route_epoch);
        }
        RpcResponse::Compact {
            files_compacted,
            bytes_rewritten,
        } => {
            let mut b = root.init_compact();
            b.set_files_compacted(*files_compacted);
            b.set_bytes_rewritten(*bytes_rewritten);
        }
        RpcResponse::ScanRange { pairs, has_more } => {
            check_limit("scan_range.pairs", pairs.len(), MAX_ROWS_PER_PAGE)?;
            let mut b = root.init_scan_range();
            b.set_has_more(*has_more);
            let mut list = b.init_pairs(pairs.len() as u32);
            for (i, pair) in pairs.iter().enumerate() {
                check_limit("kv.key", pair.key.len(), MAX_KEY_BYTES)?;
                check_limit("kv.val", pair.val.len(), MAX_VAL_BYTES)?;
                let mut p = list.reborrow().get(i as u32);
                p.set_key(pair.key.as_slice());
                p.set_val(pair.val.as_slice());
            }
        }
        RpcResponse::SkipScanPrefixes { prefixes, has_more } => {
            check_limit(
                "skip_scan.prefixes",
                prefixes.len(),
                MAX_PREFIXES_PER_SKIP_SCAN,
            )?;
            let mut b = root.init_skip_scan_prefixes();
            b.set_has_more(*has_more);
            let mut list = b.init_prefixes(prefixes.len() as u32);
            for (i, prefix) in prefixes.iter().enumerate() {
                check_limit("skip_scan.prefix", prefix.len(), MAX_KEY_BYTES)?;
                list.set(i as u32, prefix.as_slice());
            }
        }
        RpcResponse::OutboxApply {
            applied_count,
            last_seq,
        } => {
            let mut b = root.init_outbox_apply();
            b.set_applied_count(*applied_count);
            b.set_last_seq(*last_seq);
        }
        RpcResponse::TempPin { expires_at_ms } => {
            let mut b = root.init_temp_pin();
            b.set_expires_at_ms(*expires_at_ms);
        }
        RpcResponse::SyncRoutes {
            routes,
            latest_route_epoch,
            has_more,
            table_groups,
        } => {
            check_limit("sync_routes.routes", routes.len(), MAX_ROUTES_PER_PAGE)?;
            check_limit(
                "sync_routes.table_groups",
                table_groups.len(),
                MAX_TABLE_GROUPS,
            )?;
            let mut b = root.init_sync_routes();
            b.set_latest_route_epoch(*latest_route_epoch);
            b.set_has_more(*has_more);
            {
                let mut list = b.reborrow().init_routes(routes.len() as u32);
                for (i, info) in routes.iter().enumerate() {
                    write_route_info(list.reborrow().get(i as u32), info)?;
                }
            }
            let mut tg_list = b.init_table_groups(table_groups.len() as u32);
            for (i, tg) in table_groups.iter().enumerate() {
                write_table_group_info(tg_list.reborrow().get(i as u32), tg)?;
            }
        }
        RpcResponse::Health {
            node_id,
            shard_count,
            uptime_ms,
            status,
        } => {
            check_limit("health.status", status.len(), MAX_TEXT_FIELD_BYTES)?;
            let mut b = root.init_health();
            b.set_node_id(*node_id);
            b.set_shard_count(*shard_count);
            b.set_uptime_ms(*uptime_ms);
            b.set_status(status.as_str());
        }
        RpcResponse::ExecBatch { results, tx_seq } => {
            check_limit("exec_batch.results", results.len(), MAX_BATCH_STMTS)?;
            let mut b = root.init_exec_batch();
            b.set_tx_seq(*tx_seq);
            let mut list = b.init_results(results.len() as u32);
            for (i, res) in results.iter().enumerate() {
                write_batch_stmt_result(list.reborrow().get(i as u32), res);
            }
        }
        RpcResponse::QueryOutbox {
            pending_count,
            max_outbox_seq,
            watermarks,
        } => {
            check_limit("query_outbox.watermarks", watermarks.len(), MAX_WATERMARKS)?;
            let mut b = root.init_query_outbox();
            b.set_pending_count(*pending_count);
            b.set_max_outbox_seq(*max_outbox_seq);
            let mut list = b.init_watermarks(watermarks.len() as u32);
            for (i, wm) in watermarks.iter().enumerate() {
                write_outbox_watermark(list.reborrow().get(i as u32), wm);
            }
        }
        RpcResponse::Drain { drained_shards, ok } => {
            let mut b = root.init_drain();
            b.set_drained_shards(*drained_shards);
            b.set_ok(*ok);
        }
    }
    finalize_message(&msg)
}

pub fn decode_response(bytes: &[u8]) -> Result<RpcResponse, ProtoError> {
    let reader = open_message(bytes)?;
    let root = reader.get_root::<rpc_response::Reader<'_>>()?;
    match root.which()? {
        rpc_response::Error(r) => {
            let r = r?;
            Ok(RpcResponse::Error(RpcErrorPayload {
                code: decode_error_code(r.get_code()?),
                message: read_text("error.message", r.get_message(), MAX_TEXT_FIELD_BYTES)?,
                latest_route_epoch: r.get_latest_route_epoch(),
                owner_node_id: r.get_owner_node_id(),
                owner_addr: read_text(
                    "error.owner_addr",
                    r.get_owner_addr(),
                    MAX_TEXT_FIELD_BYTES,
                )?,
            }))
        }
        rpc_response::Exec(r) => {
            let r = r?;
            Ok(RpcResponse::Exec {
                rows_affected: r.get_rows_affected(),
                last_insert_rowid: r.get_last_insert_rowid(),
            })
        }
        rpc_response::Query(r) => {
            let r = r?;
            Ok(RpcResponse::Query {
                columns: read_columns(r.get_columns()?)?,
                rows: read_sql_rows(r.get_rows()?)?,
                next_cursor: read_data("query.next_cursor", r.get_next_cursor(), MAX_KEY_BYTES)?,
                has_more: r.get_has_more(),
            })
        }
        rpc_response::TxBegin(r) => {
            let r = r?;
            Ok(RpcResponse::TxBegin {
                tx_id: r.get_tx_id(),
                expires_at_ms: r.get_expires_at_ms(),
            })
        }
        rpc_response::TxStep(r) => {
            let r = r?;
            Ok(RpcResponse::TxStep {
                rows_affected: r.get_rows_affected(),
                columns: read_columns(r.get_columns()?)?,
                rows: read_sql_rows(r.get_rows()?)?,
            })
        }
        rpc_response::TxCommit(r) => {
            let r = r?;
            Ok(RpcResponse::TxCommit {
                committed_seq: r.get_committed_seq(),
            })
        }
        rpc_response::TxRollback(()) => Ok(RpcResponse::TxRollback),
        rpc_response::Ddl(r) => {
            let r = r?;
            Ok(RpcResponse::Ddl {
                schema_version: r.get_schema_version(),
            })
        }
        rpc_response::Split(r) => {
            let r = r?;
            Ok(RpcResponse::Split {
                left_shard_id: r.get_left_shard_id(),
                right_shard_id: r.get_right_shard_id(),
                route_epoch: r.get_route_epoch(),
            })
        }
        rpc_response::Compact(r) => {
            let r = r?;
            Ok(RpcResponse::Compact {
                files_compacted: r.get_files_compacted(),
                bytes_rewritten: r.get_bytes_rewritten(),
            })
        }
        rpc_response::ScanRange(r) => {
            let r = r?;
            let list = r.get_pairs()?;
            let mut pairs =
                try_vec_with_capacity("scan_range.pairs", list.len() as usize, MAX_ROWS_PER_PAGE)?;
            for i in 0..list.len() {
                let p = list.get(i);
                pairs.push(KvPair {
                    key: read_data("kv.key", p.get_key(), MAX_KEY_BYTES)?,
                    val: read_data("kv.val", p.get_val(), MAX_VAL_BYTES)?,
                });
            }
            Ok(RpcResponse::ScanRange {
                pairs,
                has_more: r.get_has_more(),
            })
        }
        rpc_response::SkipScanPrefixes(r) => {
            let r = r?;
            let list = r.get_prefixes()?;
            let mut prefixes = try_vec_with_capacity(
                "skip_scan.prefixes",
                list.len() as usize,
                MAX_PREFIXES_PER_SKIP_SCAN,
            )?;
            for i in 0..list.len() {
                prefixes.push(read_data("skip_scan.prefix", list.get(i), MAX_KEY_BYTES)?);
            }
            Ok(RpcResponse::SkipScanPrefixes {
                prefixes,
                has_more: r.get_has_more(),
            })
        }
        rpc_response::OutboxApply(r) => {
            let r = r?;
            Ok(RpcResponse::OutboxApply {
                applied_count: r.get_applied_count(),
                last_seq: r.get_last_seq(),
            })
        }
        rpc_response::TempPin(r) => {
            let r = r?;
            Ok(RpcResponse::TempPin {
                expires_at_ms: r.get_expires_at_ms(),
            })
        }
        rpc_response::SyncRoutes(r) => {
            let r = r?;
            let list = r.get_routes()?;
            let mut routes = try_vec_with_capacity(
                "sync_routes.routes",
                list.len() as usize,
                MAX_ROUTES_PER_PAGE,
            )?;
            for i in 0..list.len() {
                routes.push(read_route_info(list.get(i))?);
            }
            let tg_list = r.get_table_groups()?;
            let mut table_groups = try_vec_with_capacity(
                "sync_routes.table_groups",
                tg_list.len() as usize,
                MAX_TABLE_GROUPS,
            )?;
            for i in 0..tg_list.len() {
                table_groups.push(read_table_group_info(tg_list.get(i))?);
            }
            Ok(RpcResponse::SyncRoutes {
                routes,
                latest_route_epoch: r.get_latest_route_epoch(),
                has_more: r.get_has_more(),
                table_groups,
            })
        }
        rpc_response::Health(r) => {
            let r = r?;
            Ok(RpcResponse::Health {
                node_id: r.get_node_id(),
                shard_count: r.get_shard_count(),
                uptime_ms: r.get_uptime_ms(),
                status: read_text("health.status", r.get_status(), MAX_TEXT_FIELD_BYTES)?,
            })
        }
        rpc_response::ExecBatch(r) => {
            let r = r?;
            let list = r.get_results()?;
            let mut results = try_vec_with_capacity(
                "exec_batch.results",
                list.len() as usize,
                MAX_BATCH_STMTS,
            )?;
            for i in 0..list.len() {
                results.push(read_batch_stmt_result(list.get(i)));
            }
            Ok(RpcResponse::ExecBatch {
                results,
                tx_seq: r.get_tx_seq(),
            })
        }
        rpc_response::QueryOutbox(r) => {
            let r = r?;
            let list = r.get_watermarks()?;
            let mut watermarks = try_vec_with_capacity(
                "query_outbox.watermarks",
                list.len() as usize,
                MAX_WATERMARKS,
            )?;
            for i in 0..list.len() {
                watermarks.push(read_outbox_watermark(list.get(i)));
            }
            Ok(RpcResponse::QueryOutbox {
                pending_count: r.get_pending_count(),
                max_outbox_seq: r.get_max_outbox_seq(),
                watermarks,
            })
        }
        rpc_response::Drain(r) => {
            let r = r?;
            Ok(RpcResponse::Drain {
                drained_shards: r.get_drained_shards(),
                ok: r.get_ok(),
            })
        }
    }
}
