//! Strict SQL statement classification, parameter binding, bounded query
//! execution, and cursor codec helpers for lane handlers.

use std::num::NonZero;

use crc32fast::Hasher;
use morzedb_proto::{SqlRow, SqlValue, MAX_ROWS_PER_PAGE};
use morzedb_sql::strip_leading_comments;
use morzedb_turso_lsm::LaneDbHandle;
use turso_core::{NonNan, Numeric, StepResult, Value};
use turso_parser::ast::{
    Cmd, Expr, FrameBound, FromClause, FunctionTail, GroupBy, JoinConstraint, OneSelect, Over,
    PragmaBody, ResultColumn, Select, SelectBody, SelectTable, SortedColumn, Stmt, Window,
    WindowDef, With,
};
use turso_parser::parser::Parser;

const CURSOR_MAGIC: [u8; 4] = *b"MQC1";
const CURSOR_LEN: usize = 16;
const MAX_SAVEPOINT_NAME_LEN: usize = 128;

/// Maximum offset accepted in a query pagination cursor.
pub const MAX_QUERY_CURSOR_OFFSET: u64 = 10_000;

/// Maximum total byte size of `SqlValue` payloads returned in a single query page.
pub const MAX_QUERY_RESULT_BYTES: usize = 4 * 1024 * 1024;

/// Security classification of a SQL statement string.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlKind {
    ReadOnly,
    MutatingDml,
    Ddl,
    TxControl,
    Forbidden,
    MultiStmt,
}

fn is_forbidden_fn_name(name: &str) -> bool {
    name.eq_ignore_ascii_case("load_extension")
}

fn expr_has_forbidden(expr: &Expr) -> bool {
    match expr {
        Expr::Between {
            lhs, start, end, ..
        } => expr_has_forbidden(lhs) || expr_has_forbidden(start) || expr_has_forbidden(end),
        Expr::Binary(lhs, _, rhs) => expr_has_forbidden(lhs) || expr_has_forbidden(rhs),
        Expr::Case {
            base,
            when_then_pairs,
            else_expr,
        } => {
            base.as_deref().is_some_and(expr_has_forbidden)
                || when_then_pairs
                    .iter()
                    .any(|(w, t)| expr_has_forbidden(w) || expr_has_forbidden(t))
                || else_expr.as_deref().is_some_and(expr_has_forbidden)
        }
        Expr::Cast { expr, .. }
        | Expr::Collate(expr, _)
        | Expr::IsNull(expr)
        | Expr::NotNull(expr)
        | Expr::Unary(_, expr) => expr_has_forbidden(expr),
        Expr::Exists(select) | Expr::Subquery(select) => select_has_forbidden(select),
        Expr::FieldAccess { base, .. } => expr_has_forbidden(base),
        Expr::FunctionCall {
            name,
            args,
            order_by,
            within_group,
            filter_over,
            ..
        } => {
            is_forbidden_fn_name(name.as_str())
                || args.iter().any(|a| expr_has_forbidden(a))
                || order_by.iter().any(sorted_col_has_forbidden)
                || within_group.iter().any(sorted_col_has_forbidden)
                || fn_tail_has_forbidden(filter_over)
        }
        Expr::FunctionCallStar { name, filter_over } => {
            is_forbidden_fn_name(name.as_str()) || fn_tail_has_forbidden(filter_over)
        }
        Expr::InList { lhs, rhs, .. } => {
            expr_has_forbidden(lhs) || rhs.iter().any(|r| expr_has_forbidden(r))
        }
        Expr::InSelect { lhs, rhs, .. } => {
            expr_has_forbidden(lhs) || select_has_forbidden(rhs)
        }
        Expr::InTable { lhs, rhs, args, .. } => {
            expr_has_forbidden(lhs)
                || is_forbidden_fn_name(rhs.name.as_str())
                || args.iter().any(|a| expr_has_forbidden(a))
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            expr_has_forbidden(lhs)
                || expr_has_forbidden(rhs)
                || escape.as_deref().is_some_and(expr_has_forbidden)
        }
        Expr::Parenthesized(exprs) => exprs.iter().any(|e| expr_has_forbidden(e)),
        Expr::Raise(_, expr) => expr.as_deref().is_some_and(expr_has_forbidden),
        Expr::SubqueryResult { lhs, .. } => lhs.as_deref().is_some_and(expr_has_forbidden),
        Expr::Array { elements } => elements.iter().any(|e| expr_has_forbidden(e)),
        Expr::Subscript { base, index } => expr_has_forbidden(base) || expr_has_forbidden(index),
        Expr::Register(_)
        | Expr::DoublyQualified(..)
        | Expr::Id(_)
        | Expr::Column { .. }
        | Expr::RowId { .. }
        | Expr::Literal(_)
        | Expr::Name(_)
        | Expr::Qualified(..)
        | Expr::Variable(_)
        | Expr::Default => false,
    }
}

fn fn_tail_has_forbidden(tail: &FunctionTail) -> bool {
    tail.filter_clause.as_deref().is_some_and(expr_has_forbidden)
        || match &tail.over_clause {
            Some(Over::Window(w)) => window_has_forbidden(w),
            Some(Over::Name(_)) | None => false,
        }
}

fn frame_bound_has_forbidden(bound: &FrameBound) -> bool {
    match bound {
        FrameBound::Following(e) | FrameBound::Preceding(e) => expr_has_forbidden(e),
        FrameBound::CurrentRow | FrameBound::UnboundedFollowing | FrameBound::UnboundedPreceding => {
            false
        }
    }
}

fn window_has_forbidden(w: &Window) -> bool {
    w.partition_by.iter().any(|e| expr_has_forbidden(e))
        || w.order_by.iter().any(sorted_col_has_forbidden)
        || w.frame_clause.as_ref().is_some_and(|fc| {
            frame_bound_has_forbidden(&fc.start)
                || fc.end.as_ref().is_some_and(frame_bound_has_forbidden)
        })
}

fn window_def_has_forbidden(wd: &WindowDef) -> bool {
    window_has_forbidden(&wd.window)
}

fn sorted_col_has_forbidden(sc: &SortedColumn) -> bool {
    expr_has_forbidden(&sc.expr)
}

fn result_col_has_forbidden(col: &ResultColumn) -> bool {
    match col {
        ResultColumn::Expr(e, _) => expr_has_forbidden(e),
        ResultColumn::Star | ResultColumn::TableStar(_) => false,
    }
}

fn select_table_has_forbidden(tbl: &SelectTable) -> bool {
    match tbl {
        SelectTable::Table(..) => false,
        SelectTable::TableCall(qname, args, _) => {
            is_forbidden_fn_name(qname.name.as_str()) || args.iter().any(|a| expr_has_forbidden(a))
        }
        SelectTable::Select(select, _) => select_has_forbidden(select),
        SelectTable::Sub(from, _) => from_has_forbidden(from),
    }
}

fn from_has_forbidden(from: &FromClause) -> bool {
    select_table_has_forbidden(&from.select)
        || from.joins.iter().any(|j| {
            select_table_has_forbidden(&j.table)
                || match &j.constraint {
                    Some(JoinConstraint::On(e)) => expr_has_forbidden(e),
                    Some(JoinConstraint::Using(_)) | None => false,
                }
        })
}

fn group_by_has_forbidden(gb: &GroupBy) -> bool {
    gb.exprs.iter().any(|e| expr_has_forbidden(e))
        || gb.having.as_deref().is_some_and(expr_has_forbidden)
}

fn one_select_has_forbidden(one: &OneSelect) -> bool {
    match one {
        OneSelect::Select {
            columns,
            from,
            where_clause,
            group_by,
            window_clause,
            ..
        } => {
            columns.iter().any(result_col_has_forbidden)
                || from.as_ref().is_some_and(from_has_forbidden)
                || where_clause.as_deref().is_some_and(expr_has_forbidden)
                || group_by.as_ref().is_some_and(group_by_has_forbidden)
                || window_clause.iter().any(window_def_has_forbidden)
        }
        OneSelect::Values(rows) => rows
            .iter()
            .any(|row| row.iter().any(|e| expr_has_forbidden(e))),
    }
}

fn select_body_has_forbidden(body: &SelectBody) -> bool {
    one_select_has_forbidden(&body.select)
        || body
            .compounds
            .iter()
            .any(|c| one_select_has_forbidden(&c.select))
}

fn with_has_forbidden(with: &With) -> bool {
    with.ctes.iter().any(|cte| select_has_forbidden(&cte.select))
}

fn select_has_forbidden(select: &Select) -> bool {
    select.with.as_ref().is_some_and(with_has_forbidden)
        || select_body_has_forbidden(&select.body)
        || select.order_by.iter().any(sorted_col_has_forbidden)
        || select.limit.as_ref().is_some_and(|lim| {
            expr_has_forbidden(&lim.expr)
                || lim.offset.as_deref().is_some_and(expr_has_forbidden)
        })
}

fn classify_pragma_ast(name: &str, body: Option<&PragmaBody>) -> SqlKind {
    // Reject all PRAGMA writes and unknown pragmas; only allow safe read-only schema queries.
    if matches!(body, Some(PragmaBody::Equals(_))) {
        return SqlKind::Forbidden;
    }
    let allowed = name.eq_ignore_ascii_case("table_info")
        || name.eq_ignore_ascii_case("table_list")
        || name.eq_ignore_ascii_case("index_list")
        || name.eq_ignore_ascii_case("index_info")
        || name.eq_ignore_ascii_case("foreign_key_list");
    if allowed {
        SqlKind::ReadOnly
    } else {
        SqlKind::Forbidden
    }
}

fn classify_stmt(stmt: &Stmt) -> SqlKind {
    match stmt {
        Stmt::Select(select) => {
            if select_has_forbidden(select) {
                SqlKind::Forbidden
            } else {
                SqlKind::ReadOnly
            }
        }
        Stmt::Insert { .. } | Stmt::Update(..) | Stmt::Delete { .. } => SqlKind::MutatingDml,
        Stmt::CreateTable { .. }
        | Stmt::CreateIndex { .. }
        | Stmt::CreateView { .. }
        | Stmt::CreateMaterializedView { .. }
        | Stmt::CreateTrigger { .. }
        | Stmt::CreateVirtualTable(..)
        | Stmt::CreateType { .. }
        | Stmt::CreateDomain { .. }
        | Stmt::CreateSequence { .. }
        | Stmt::DropTable { .. }
        | Stmt::DropIndex { .. }
        | Stmt::DropView { .. }
        | Stmt::DropTrigger { .. }
        | Stmt::DropType { .. }
        | Stmt::DropDomain { .. }
        | Stmt::DropSequence { .. }
        | Stmt::AlterTable(..)
        | Stmt::Reindex { .. }
        | Stmt::Vacuum { .. }
        | Stmt::Analyze { .. }
        | Stmt::Optimize { .. } => SqlKind::Ddl,
        Stmt::Begin { .. }
        | Stmt::Commit { .. }
        | Stmt::Rollback { .. }
        | Stmt::Savepoint { .. }
        | Stmt::Release { .. } => SqlKind::TxControl,
        Stmt::Attach { .. } | Stmt::Detach { .. } => SqlKind::Forbidden,
        Stmt::Pragma { name, body } => classify_pragma_ast(name.name.as_str(), body.as_ref()),
    }
}

fn classify_cmd(cmd: &Cmd) -> SqlKind {
    match cmd {
        Cmd::Stmt(stmt) => classify_stmt(stmt),
        Cmd::Explain(stmt) | Cmd::ExplainQueryPlan { stmt, .. } => match classify_stmt(stmt) {
            SqlKind::ReadOnly => SqlKind::ReadOnly,
            _ => SqlKind::Forbidden,
        },
    }
}

/// Strictly classify a SQL statement by parsing it with `turso_parser::parser::Parser`.
///
/// Fails closed on empty SQL, parse errors, unknown/forbidden statements,
/// `load_extension(...)` calls, `ATTACH`/`DETACH`, `PRAGMA` writes, and multi-statement inputs.
pub fn classify_sql(sql: &str) -> Result<SqlKind, String> {
    let stripped = strip_leading_comments(sql);
    if stripped.is_empty() {
        return Err("empty SQL statement".to_string());
    }
    let mut parser = Parser::new(stripped.as_bytes());
    let first_cmd = parser
        .next_cmd()
        .map_err(|e| format!("SQL parse error: {e}"))?;
    let Some(cmd) = first_cmd else {
        return Err("empty SQL statement".to_string());
    };
    match parser.next_cmd() {
        Ok(None) => {}
        Ok(Some(_)) | Err(_) => return Ok(SqlKind::MultiStmt),
    }
    Ok(classify_cmd(&cmd))
}

/// Validate a savepoint name (non-empty, bounded length, ASCII identifier characters).
pub fn validate_savepoint_name(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("savepoint name must not be empty".to_string());
    }
    if name.len() > MAX_SAVEPOINT_NAME_LEN {
        return Err(format!(
            "savepoint name length {} exceeds max {MAX_SAVEPOINT_NAME_LEN}",
            name.len()
        ));
    }
    let mut bytes = name.bytes();
    let Some(first) = bytes.next() else {
        return Err("savepoint name must not be empty".to_string());
    };
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return Err(format!("invalid savepoint name '{name}'"));
    }
    if !bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_') {
        return Err(format!("invalid savepoint name '{name}'"));
    }
    Ok(())
}

/// Convert a wire [`SqlValue`] into a `turso_core::Value`.
pub fn sql_value_to_turso(val: &SqlValue) -> Result<Value, String> {
    match val {
        SqlValue::Null => Ok(Value::Null),
        SqlValue::Int(i) => Ok(Value::from_i64(*i)),
        SqlValue::Real(f) => match NonNan::new(*f) {
            Some(nn) => Ok(Value::Numeric(Numeric::Float(nn))),
            None => Ok(Value::Null),
        },
        SqlValue::Text(s) => Ok(Value::from_text(s.clone())),
        SqlValue::Blob(b) => Ok(Value::Blob(b.clone())),
    }
}

/// Convert an owned wire [`SqlValue`] into a `turso_core::Value` without cloning text/blobs.
pub fn sql_value_to_turso_owned(val: SqlValue) -> Result<Value, String> {
    match val {
        SqlValue::Null => Ok(Value::Null),
        SqlValue::Int(i) => Ok(Value::from_i64(i)),
        SqlValue::Real(f) => match NonNan::new(f) {
            Some(nn) => Ok(Value::Numeric(Numeric::Float(nn))),
            None => Ok(Value::Null),
        },
        SqlValue::Text(s) => Ok(Value::from_text(s)),
        SqlValue::Blob(b) => Ok(Value::Blob(b)),
    }
}

/// Convert a `turso_core::Value` into a wire [`SqlValue`].
pub fn turso_value_to_sql(val: &Value) -> SqlValue {
    match val {
        Value::Null => SqlValue::Null,
        Value::Numeric(Numeric::Integer(i)) => SqlValue::Int(*i),
        Value::Numeric(Numeric::Float(f)) => SqlValue::Real(f64::from(*f)),
        Value::Text(t) => SqlValue::Text(t.as_str().to_string()),
        Value::Blob(b) => SqlValue::Blob(b.clone()),
    }
}

/// Bind positional wire parameters onto a prepared `turso_core::Statement`.
pub fn bind_stmt_params(
    stmt: &mut turso_core::Statement,
    params: &[SqlValue],
) -> Result<(), String> {
    for (idx, param) in params.iter().enumerate() {
        let one_based = NonZero::new(idx.saturating_add(1))
            .ok_or_else(|| "parameter index overflow".to_string())?;
        let val = sql_value_to_turso(param)?;
        stmt.bind_at(one_based, val)
            .map_err(|e| format!("failed to bind parameter {}: {e}", idx + 1))?;
    }
    Ok(())
}

/// Bind owned positional wire parameters onto a prepared `turso_core::Statement`,
/// moving `Text`/`Blob` payloads without cloning.
pub fn bind_stmt_params_owned(
    stmt: &mut turso_core::Statement,
    params: Vec<SqlValue>,
) -> Result<(), String> {
    for (idx, param) in params.into_iter().enumerate() {
        let one_based = NonZero::new(idx.saturating_add(1))
            .ok_or_else(|| "parameter index overflow".to_string())?;
        let val = sql_value_to_turso_owned(param)?;
        stmt.bind_at(one_based, val)
            .map_err(|e| format!("failed to bind parameter {}: {e}", idx + 1))?;
    }
    Ok(())
}

/// Encode a query pagination offset cursor with magic header and CRC32.
pub fn encode_query_cursor(offset: u64) -> Vec<u8> {
    let mut buf = Vec::with_capacity(CURSOR_LEN);
    buf.extend_from_slice(&CURSOR_MAGIC);
    buf.extend_from_slice(&offset.to_le_bytes());
    let mut hasher = Hasher::new();
    hasher.update(&buf);
    buf.extend_from_slice(&hasher.finalize().to_le_bytes());
    buf
}

/// Decode and validate a query pagination offset cursor.
///
/// An empty slice decodes to `0`. Any malformed, oversized, or corrupt cursor
/// returns `Err`.
pub fn decode_query_cursor(cursor: &[u8]) -> Result<u64, String> {
    if cursor.is_empty() {
        return Ok(0);
    }
    if cursor.len() != CURSOR_LEN {
        return Err(format!(
            "invalid query cursor length: {} (expected {CURSOR_LEN})",
            cursor.len()
        ));
    }
    if cursor[0..4] != CURSOR_MAGIC {
        return Err("invalid query cursor magic".to_string());
    }
    let expected_crc = u32::from_le_bytes([cursor[12], cursor[13], cursor[14], cursor[15]]);
    let mut hasher = Hasher::new();
    hasher.update(&cursor[0..12]);
    let actual_crc = hasher.finalize();
    if expected_crc != actual_crc {
        return Err(format!(
            "corrupt query cursor checksum: expected 0x{expected_crc:08x}, got 0x{actual_crc:08x}"
        ));
    }
    let offset = u64::from_le_bytes([
        cursor[4], cursor[5], cursor[6], cursor[7], cursor[8], cursor[9], cursor[10], cursor[11],
    ]);
    if offset > MAX_QUERY_CURSOR_OFFSET {
        return Err(format!(
            "query cursor offset {offset} exceeds max {MAX_QUERY_CURSOR_OFFSET}; use keyset pagination (WHERE pk > ?) for deep scans"
        ));
    }
    Ok(offset)
}

/// Execute a read-only query stopping immediately at `offset + limit + 1` rows.
pub fn execute_query_bounded(
    db: &LaneDbHandle,
    sql: &str,
    params: &[SqlValue],
    limit: usize,
    offset: usize,
    max_vm_steps: Option<u64>,
) -> Result<(Vec<String>, Vec<SqlRow>, bool), String> {
    execute_query_bounded_async(db, sql, params, limit, offset, max_vm_steps, || {
        Err("unexpected async IO yield in query execution".to_string())
    })
}

fn sql_value_byte_len(val: &SqlValue) -> usize {
    match val {
        SqlValue::Null => 0,
        SqlValue::Int(_) | SqlValue::Real(_) => 8,
        SqlValue::Text(s) => s.len(),
        SqlValue::Blob(b) => b.len(),
    }
}

fn sql_row_byte_len(values: &[SqlValue]) -> usize {
    values
        .iter()
        .fold(0usize, |acc, v| acc.saturating_add(sql_value_byte_len(v)))
}

/// Execute a read-only query cooperatively, invoking `on_io` whenever
/// `stmt.step()` returns [`StepResult::IO`].
pub fn execute_query_bounded_async<F>(
    db: &LaneDbHandle,
    sql: &str,
    params: &[SqlValue],
    limit: usize,
    offset: usize,
    max_vm_steps: Option<u64>,
    on_io: F,
) -> Result<(Vec<String>, Vec<SqlRow>, bool), String>
where
    F: FnMut() -> Result<(), String>,
{
    let mut stmt = db
        .conn
        .prepare(sql)
        .map_err(|e| format!("prepare error: {e}"))?;
    bind_stmt_params(&mut stmt, params)?;
    execute_query_stmt_bounded_async(db, &mut stmt, limit, offset, max_vm_steps, on_io)
}

/// Variant of [`execute_query_bounded_async`] taking owned `params` to move
/// `Text`/`Blob` payloads without cloning.
pub fn execute_query_bounded_async_owned<F>(
    db: &LaneDbHandle,
    sql: &str,
    params: Vec<SqlValue>,
    limit: usize,
    offset: usize,
    max_vm_steps: Option<u64>,
    on_io: F,
) -> Result<(Vec<String>, Vec<SqlRow>, bool), String>
where
    F: FnMut() -> Result<(), String>,
{
    let mut stmt = db
        .conn
        .prepare(sql)
        .map_err(|e| format!("prepare error: {e}"))?;
    bind_stmt_params_owned(&mut stmt, params)?;
    execute_query_stmt_bounded_async(db, &mut stmt, limit, offset, max_vm_steps, on_io)
}

fn execute_query_stmt_bounded_async<F>(
    db: &LaneDbHandle,
    stmt: &mut turso_core::Statement,
    limit: usize,
    offset: usize,
    max_vm_steps: Option<u64>,
    mut on_io: F,
) -> Result<(Vec<String>, Vec<SqlRow>, bool), String>
where
    F: FnMut() -> Result<(), String>,
{
    let clamped_limit = limit.clamp(1, MAX_ROWS_PER_PAGE);
    db.set_max_vm_steps(max_vm_steps);
    let cols: Vec<String> = (0..stmt.num_columns())
        .map(|i| stmt.get_column_name(i).into_owned())
        .collect();

    let mut rows = Vec::with_capacity(clamped_limit.min(64));
    let mut total_bytes = 0usize;
    let mut seen = 0usize;
    let mut has_more = false;
    loop {
        match stmt.step().map_err(|e| format!("query step error: {e}"))? {
            StepResult::Row => {
                if seen < offset {
                    seen = seen.saturating_add(1);
                    continue;
                }
                if rows.len() >= clamped_limit {
                    has_more = true;
                    break;
                }
                if let Some(row) = stmt.row() {
                    let values: Vec<SqlValue> = row.get_values().map(turso_value_to_sql).collect();
                    let row_bytes = sql_row_byte_len(&values);
                    let new_total = total_bytes.saturating_add(row_bytes);
                    if new_total > MAX_QUERY_RESULT_BYTES {
                        if rows.is_empty() {
                            stmt.reset_best_effort();
                            return Err("single query row exceeds max_query_result_bytes".to_string());
                        }
                        has_more = true;
                        break;
                    }
                    total_bytes = new_total;
                    rows.push(SqlRow { values });
                }
                seen = seen.saturating_add(1);
            }
            StepResult::Done => break,
            StepResult::IO => {
                if let Err(err) = on_io() {
                    stmt.reset_best_effort();
                    return Err(err);
                }
            }
            StepResult::Interrupt => {
                stmt.reset_best_effort();
                return Err("query exceeded max_vm_steps".to_string());
            }
            StepResult::Busy => {
                stmt.reset_best_effort();
                return Err("database busy".to_string());
            }
            StepResult::Yield | StepResult::Sleep { .. } => continue,
        }
    }
    stmt.reset_best_effort();
    Ok((cols, rows, has_more))
}

/// Execute a DML or transaction-step statement asynchronously, calling `on_io`
/// whenever `turso_core` yields `StepResult::IO`.
pub(crate) fn execute_step_bounded_async<F>(
    db: &LaneDbHandle,
    sql: &str,
    params: &[SqlValue],
    max_rows: usize,
    max_vm_steps: Option<u64>,
    on_io: F,
) -> Result<(u64, i64, Vec<String>, Vec<SqlRow>), String>
where
    F: FnMut() -> Result<(), String>,
{
    let mut stmt = db
        .conn
        .prepare(sql)
        .map_err(|e| format!("prepare error: {e}"))?;
    bind_stmt_params(&mut stmt, params)?;
    execute_step_stmt_bounded_async(db, &mut stmt, max_rows, max_vm_steps, on_io)
}

/// Variant of [`execute_step_bounded_async`] taking owned `params` to move
/// `Text`/`Blob` payloads without cloning.
pub(crate) fn execute_step_bounded_async_owned<F>(
    db: &LaneDbHandle,
    sql: &str,
    params: Vec<SqlValue>,
    max_rows: usize,
    max_vm_steps: Option<u64>,
    on_io: F,
) -> Result<(u64, i64, Vec<String>, Vec<SqlRow>), String>
where
    F: FnMut() -> Result<(), String>,
{
    let mut stmt = db
        .conn
        .prepare(sql)
        .map_err(|e| format!("prepare error: {e}"))?;
    bind_stmt_params_owned(&mut stmt, params)?;
    execute_step_stmt_bounded_async(db, &mut stmt, max_rows, max_vm_steps, on_io)
}

fn execute_step_stmt_bounded_async<F>(
    db: &LaneDbHandle,
    stmt: &mut turso_core::Statement,
    max_rows: usize,
    max_vm_steps: Option<u64>,
    mut on_io: F,
) -> Result<(u64, i64, Vec<String>, Vec<SqlRow>), String>
where
    F: FnMut() -> Result<(), String>,
{
    let row_cap = max_rows.clamp(1, MAX_ROWS_PER_PAGE);
    db.set_max_vm_steps(max_vm_steps);
    let cols: Vec<String> = (0..stmt.num_columns())
        .map(|i| stmt.get_column_name(i).into_owned())
        .collect();

    let mut rows = Vec::new();
    loop {
        match stmt.step().map_err(|e| format!("step error: {e}"))? {
            StepResult::Row => {
                if rows.len() >= row_cap {
                    stmt.reset_best_effort();
                    return Err(format!("result row count exceeded cap {row_cap}"));
                }
                if let Some(row) = stmt.row() {
                    let values = row.get_values().map(turso_value_to_sql).collect();
                    rows.push(SqlRow { values });
                }
            }
            StepResult::Done => break,
            StepResult::IO => {
                if let Err(err) = on_io() {
                    stmt.reset_best_effort();
                    return Err(err);
                }
            }
            StepResult::Interrupt => {
                stmt.reset_best_effort();
                return Err("statement exceeded max_vm_steps".to_string());
            }
            StepResult::Busy => {
                stmt.reset_best_effort();
                return Err("database busy".to_string());
            }
            StepResult::Yield | StepResult::Sleep { .. } => continue,
        }
    }
    let changes = stmt.n_change().max(0) as u64;
    let last_rowid = db.conn.last_insert_rowid();
    Ok((changes, last_rowid, cols, rows))
}

/// Execute a DML or transaction-step statement enforcing `max_rows` and `max_vm_steps`.
pub fn execute_step_bounded(
    db: &LaneDbHandle,
    sql: &str,
    params: &[SqlValue],
    max_rows: usize,
    max_vm_steps: Option<u64>,
) -> Result<(u64, i64, Vec<String>, Vec<SqlRow>), String> {
    execute_step_bounded_async(db, sql, params, max_rows, max_vm_steps, || {
        Err("unexpected async IO yield in statement execution".to_string())
    })
}

/// Returns `true` when `sql` contains a mutating DDL keyword (excluding pure DML/read).
pub fn is_ddl_sql(sql: &str) -> bool {
    matches!(classify_sql(sql), Ok(SqlKind::Ddl))
}
