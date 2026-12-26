mod request;
mod response;

use capnp::message::{Builder, Reader};
use capnp::serialize;

use crate::morzedb_rpc_capnp::{
    batch_stmt, batch_stmt_result, outbox_entry, outbox_watermark, savepoint_op, shard_route_info,
    sql_row, sql_value, table_group_info, ErrorCode as CapnpErrorCode,
};
use crate::{
    BatchStmt, BatchStmtResult, ErrorCode, OutboxEntry, OutboxWatermark, ProtoError, SavepointOp,
    ShardRouteInfo, SqlRow, SqlValue, TableGroupInfo, MAX_COLUMNS, MAX_FRAME_BYTES, MAX_KEY_BYTES,
    MAX_PARAMS, MAX_ROWS_PER_PAGE, MAX_SQL_BYTES, MAX_TEXT_FIELD_BYTES, MAX_VAL_BYTES,
    READER_OPTIONS,
};

pub use request::{
    decode_request, decode_request_envelope, encode_request, encode_request_envelope,
};
pub use response::{decode_response, encode_response};

/// Tracks a conservative lower-bound byte budget while encoding a message so
/// oversized payloads fail fast with `ProtoError::FrameTooLarge` before Cap'n Proto
/// allocates unbounded segments.
#[derive(Debug, Clone, Copy)]
pub(super) struct EncodeBudget {
    used: usize,
    max: usize,
}

impl EncodeBudget {
    #[inline]
    pub(super) fn new() -> Self {
        Self {
            used: 8, // segment table header
            max: MAX_FRAME_BYTES,
        }
    }

    #[inline]
    pub(super) fn charge_bytes(&mut self, bytes: usize) -> Result<(), ProtoError> {
        let aligned = bytes.saturating_add(7) & !7;
        let next = self.used.saturating_add(aligned);
        if next > self.max {
            return Err(ProtoError::FrameTooLarge {
                len: next,
                max: self.max,
            });
        }
        self.used = next;
        Ok(())
    }

    #[inline]
    pub(super) fn charge_str(&mut self, s: &str) -> Result<(), ProtoError> {
        // Cap'n Proto text encodes UTF-8 bytes plus a trailing NUL byte.
        self.charge_bytes(s.len().saturating_add(1))
    }

    #[inline]
    pub(super) fn charge_list(&mut self, count: usize, elem_bytes: usize) -> Result<(), ProtoError> {
        self.charge_bytes(count.saturating_mul(elem_bytes))
    }
}

#[inline]
pub(super) fn check_limit(field: &'static str, len: usize, max: usize) -> Result<(), ProtoError> {
    if len > max {
        return Err(ProtoError::LimitExceeded { field, len, max });
    }
    Ok(())
}

#[inline]
pub(super) fn try_vec_with_capacity<T>(
    field: &'static str,
    len: usize,
    max: usize,
) -> Result<Vec<T>, ProtoError> {
    check_limit(field, len, max)?;
    let mut v = Vec::new();
    v.try_reserve_exact(len)
        .map_err(|_| ProtoError::OutOfMemory { field, count: len })?;
    Ok(v)
}

#[inline]
pub(super) fn copy_bytes(
    field: &'static str,
    src: &[u8],
    max: usize,
) -> Result<Vec<u8>, ProtoError> {
    let mut out = try_vec_with_capacity(field, src.len(), max)?;
    out.extend_from_slice(src);
    Ok(out)
}

#[inline]
pub(super) fn read_text(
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
pub(super) fn read_data(
    field: &'static str,
    reader: Result<&[u8], capnp::Error>,
    max: usize,
) -> Result<Vec<u8>, ProtoError> {
    let bytes = reader?;
    copy_bytes(field, bytes, max)
}

#[inline]
pub(super) fn encode_error_code(code: ErrorCode) -> CapnpErrorCode {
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
pub(super) fn decode_error_code(raw: CapnpErrorCode) -> ErrorCode {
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

pub(super) fn write_sql_value(
    mut dst: sql_value::Builder<'_>,
    val: &SqlValue,
    budget: &mut EncodeBudget,
) -> Result<(), ProtoError> {
    match val {
        SqlValue::Null => dst.set_null(()),
        SqlValue::Int(v) => dst.set_int(*v),
        SqlValue::Real(v) => dst.set_real(*v),
        SqlValue::Text(s) => {
            check_limit("sql_value.text", s.len(), MAX_VAL_BYTES)?;
            budget.charge_str(s)?;
            dst.set_text(s.as_str());
        }
        SqlValue::Blob(b) => {
            check_limit("sql_value.blob", b.len(), MAX_VAL_BYTES)?;
            budget.charge_bytes(b.len())?;
            dst.set_blob(b.as_slice());
        }
    }
    Ok(())
}

pub(super) fn read_sql_value(src: sql_value::Reader<'_>) -> Result<SqlValue, ProtoError> {
    match src.which()? {
        sql_value::Null(()) => Ok(SqlValue::Null),
        sql_value::Int(v) => Ok(SqlValue::Int(v)),
        sql_value::Real(v) => Ok(SqlValue::Real(v)),
        sql_value::Text(r) => Ok(SqlValue::Text(read_text(
            "sql_value.text",
            r,
            MAX_VAL_BYTES,
        )?)),
        sql_value::Blob(r) => Ok(SqlValue::Blob(read_data(
            "sql_value.blob",
            r,
            MAX_VAL_BYTES,
        )?)),
    }
}

pub(super) fn write_sql_params(
    mut dst: capnp::struct_list::Builder<'_, sql_value::Owned>,
    params: &[SqlValue],
    budget: &mut EncodeBudget,
) -> Result<(), ProtoError> {
    check_limit("params", params.len(), MAX_PARAMS)?;
    for (i, p) in params.iter().enumerate() {
        write_sql_value(dst.reborrow().get(i as u32), p, budget)?;
    }
    Ok(())
}

pub(super) fn read_sql_params(
    src: capnp::struct_list::Reader<'_, sql_value::Owned>,
) -> Result<Vec<SqlValue>, ProtoError> {
    let n = src.len() as usize;
    let mut out = try_vec_with_capacity("params", n, MAX_PARAMS)?;
    for i in 0..src.len() {
        out.push(read_sql_value(src.get(i))?);
    }
    Ok(out)
}

pub(super) fn write_sql_rows(
    mut dst: capnp::struct_list::Builder<'_, sql_row::Owned>,
    rows: &[SqlRow],
    budget: &mut EncodeBudget,
) -> Result<(), ProtoError> {
    for (i, row) in rows.iter().enumerate() {
        check_limit("row.values", row.values.len(), MAX_COLUMNS)?;
        budget.charge_list(row.values.len(), 24)?;
        let mut r = dst.reborrow().get(i as u32);
        let mut vals = r.reborrow().init_values(row.values.len() as u32);
        for (j, v) in row.values.iter().enumerate() {
            write_sql_value(vals.reborrow().get(j as u32), v, budget)?;
        }
    }
    Ok(())
}

pub(super) fn read_sql_rows(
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

pub(super) fn write_columns(
    mut dst: capnp::text_list::Builder<'_>,
    columns: &[String],
    budget: &mut EncodeBudget,
) -> Result<(), ProtoError> {
    for (i, col) in columns.iter().enumerate() {
        check_limit("column_name", col.len(), MAX_TEXT_FIELD_BYTES)?;
        budget.charge_str(col)?;
        dst.set(i as u32, col.as_str());
    }
    Ok(())
}

pub(super) fn read_columns(src: capnp::text_list::Reader<'_>) -> Result<Vec<String>, ProtoError> {
    let n = src.len() as usize;
    let mut out = try_vec_with_capacity("columns", n, MAX_COLUMNS)?;
    for i in 0..src.len() {
        out.push(read_text("column_name", src.get(i), MAX_TEXT_FIELD_BYTES)?);
    }
    Ok(out)
}

pub(super) fn write_savepoint_op(
    mut dst: savepoint_op::Builder<'_>,
    op: &SavepointOp,
    budget: &mut EncodeBudget,
) -> Result<(), ProtoError> {
    match op {
        SavepointOp::None => dst.set_none(()),
        SavepointOp::Begin(name) => {
            check_limit("savepoint.begin", name.len(), MAX_TEXT_FIELD_BYTES)?;
            budget.charge_str(name)?;
            dst.set_begin(name.as_str());
        }
        SavepointOp::Release(name) => {
            check_limit("savepoint.release", name.len(), MAX_TEXT_FIELD_BYTES)?;
            budget.charge_str(name)?;
            dst.set_release(name.as_str());
        }
        SavepointOp::RollbackTo(name) => {
            check_limit("savepoint.rollback_to", name.len(), MAX_TEXT_FIELD_BYTES)?;
            budget.charge_str(name)?;
            dst.set_rollback_to(name.as_str());
        }
    }
    Ok(())
}

pub(super) fn read_savepoint_op(src: savepoint_op::Reader<'_>) -> Result<SavepointOp, ProtoError> {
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

pub(super) fn write_outbox_entry(
    mut dst: outbox_entry::Builder<'_>,
    entry: &OutboxEntry,
    budget: &mut EncodeBudget,
) -> Result<(), ProtoError> {
    check_limit("outbox.op_kind", entry.op_kind.len(), MAX_TEXT_FIELD_BYTES)?;
    check_limit(
        "outbox.target_hash",
        entry.target_hash.len(),
        MAX_KEY_BYTES,
    )?;
    budget.charge_str(&entry.op_kind)?;
    budget.charge_bytes(entry.target_hash.len())?;
    dst.set_outbox_seq(entry.outbox_seq);
    dst.set_op_kind(entry.op_kind.as_str());
    dst.set_target_hash(entry.target_hash.as_slice());
    dst.set_delta(entry.delta);
    Ok(())
}

pub(super) fn read_outbox_entry(src: outbox_entry::Reader<'_>) -> Result<OutboxEntry, ProtoError> {
    Ok(OutboxEntry {
        outbox_seq: src.get_outbox_seq(),
        op_kind: read_text("outbox.op_kind", src.get_op_kind(), MAX_TEXT_FIELD_BYTES)?,
        target_hash: read_data("outbox.target_hash", src.get_target_hash(), MAX_KEY_BYTES)?,
        delta: src.get_delta(),
    })
}

pub(super) fn write_route_info(
    mut dst: shard_route_info::Builder<'_>,
    info: &ShardRouteInfo,
    budget: &mut EncodeBudget,
) -> Result<(), ProtoError> {
    check_limit("route.low_key", info.low_key.len(), MAX_KEY_BYTES)?;
    check_limit("route.high_key", info.high_key.len(), MAX_KEY_BYTES)?;
    check_limit(
        "route.owner_addr",
        info.owner_addr.len(),
        MAX_TEXT_FIELD_BYTES,
    )?;
    check_limit("route.state", info.state.len(), MAX_TEXT_FIELD_BYTES)?;
    budget.charge_bytes(info.low_key.len())?;
    budget.charge_bytes(info.high_key.len())?;
    budget.charge_str(&info.owner_addr)?;
    budget.charge_str(&info.state)?;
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

pub(super) fn read_route_info(
    src: shard_route_info::Reader<'_>,
) -> Result<ShardRouteInfo, ProtoError> {
    Ok(ShardRouteInfo {
        shard_id: src.get_shard_id(),
        group_id: src.get_group_id(),
        low_key: read_data("route.low_key", src.get_low_key(), MAX_KEY_BYTES)?,
        high_key: read_data("route.high_key", src.get_high_key(), MAX_KEY_BYTES)?,
        owner_node_id: src.get_owner_node_id(),
        owner_addr: read_text(
            "route.owner_addr",
            src.get_owner_addr(),
            MAX_TEXT_FIELD_BYTES,
        )?,
        host_lease_epoch: src.get_host_lease_epoch(),
        route_epoch: src.get_route_epoch(),
        size_bytes: src.get_size_bytes(),
        state: read_text("route.state", src.get_state(), MAX_TEXT_FIELD_BYTES)?,
        owner_lane: src.get_owner_lane(),
    })
}

pub(super) fn write_table_group_info(
    mut dst: table_group_info::Builder<'_>,
    info: &TableGroupInfo,
    budget: &mut EncodeBudget,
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
    budget.charge_str(&info.group_name)?;
    budget.charge_str(&info.shard_strategy)?;
    budget.charge_str(&info.ddl_sql)?;
    dst.set_group_id(info.group_id);
    dst.set_group_name(info.group_name.as_str());
    dst.set_shard_strategy(info.shard_strategy.as_str());
    dst.set_schema_version(info.schema_version);
    dst.set_ddl_sql(info.ddl_sql.as_str());
    Ok(())
}

pub(super) fn read_table_group_info(
    src: table_group_info::Reader<'_>,
) -> Result<TableGroupInfo, ProtoError> {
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

pub(super) fn write_batch_stmt(
    mut dst: batch_stmt::Builder<'_>,
    stmt: &BatchStmt,
    budget: &mut EncodeBudget,
) -> Result<(), ProtoError> {
    check_limit("exec_batch.sql", stmt.sql.len(), MAX_SQL_BYTES)?;
    check_limit("exec_batch.params", stmt.params.len(), MAX_PARAMS)?;
    budget.charge_str(&stmt.sql)?;
    budget.charge_list(stmt.params.len(), 24)?;
    dst.set_sql(stmt.sql.as_str());
    write_sql_params(dst.init_params(stmt.params.len() as u32), &stmt.params, budget)?;
    Ok(())
}

pub(super) fn read_batch_stmt(src: batch_stmt::Reader<'_>) -> Result<BatchStmt, ProtoError> {
    Ok(BatchStmt {
        sql: read_text("exec_batch.sql", src.get_sql(), MAX_SQL_BYTES)?,
        params: read_sql_params(src.get_params()?)?,
    })
}

pub(super) fn write_batch_stmt_result(
    mut dst: batch_stmt_result::Builder<'_>,
    res: &BatchStmtResult,
) {
    dst.set_rows_affected(res.rows_affected);
    dst.set_last_insert_rowid(res.last_insert_rowid);
}

pub(super) fn read_batch_stmt_result(src: batch_stmt_result::Reader<'_>) -> BatchStmtResult {
    BatchStmtResult {
        rows_affected: src.get_rows_affected(),
        last_insert_rowid: src.get_last_insert_rowid(),
    }
}

pub(super) fn write_outbox_watermark(
    mut dst: outbox_watermark::Builder<'_>,
    wm: &OutboxWatermark,
) {
    dst.set_source_shard_id(wm.source_shard_id);
    dst.set_applied_seq(wm.applied_seq);
}

pub(super) fn read_outbox_watermark(src: outbox_watermark::Reader<'_>) -> OutboxWatermark {
    OutboxWatermark {
        source_shard_id: src.get_source_shard_id(),
        applied_seq: src.get_applied_seq(),
    }
}

pub(super) fn finalize_message<T: capnp::message::Allocator>(
    msg: &Builder<T>,
) -> Result<Vec<u8>, ProtoError> {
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

pub(super) fn open_message<'a>(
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
