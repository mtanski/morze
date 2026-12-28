//! Public result and row types for `morzedb-client`.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use morzedb_proto::{
    BatchStmtResult, KvPair, OutboxWatermark, RpcResponse, ShardRouteInfo, SqlRow, SqlValue,
    TableGroupInfo,
};

use crate::error::DbClientError;

/// Result of a paginated SQL query.
///
/// All rows in a page share one immutable `Arc<[String]>` column name slice.
#[derive(Debug, Clone)]
pub struct QueryResult {
    pub columns: Arc<[String]>,
    pub rows: Vec<Row>,
    pub next_cursor: Vec<u8>,
    pub has_more: bool,
}

/// Single row returned by a query or interactive transaction step.
///
/// Shares column names via `Arc<[String]>` to avoid per-row string allocations.
#[derive(Debug, Clone)]
pub struct Row {
    columns: Arc<[String]>,
    values: Vec<SqlValue>,
}

impl Row {
    /// Construct a new [`Row`] sharing `columns`.
    pub fn new(columns: Arc<[String]>, values: Vec<SqlValue>) -> Self {
        Self { columns, values }
    }

    /// Column metadata shared across all rows of the result set.
    pub fn columns(&self) -> &Arc<[String]> {
        &self.columns
    }

    /// Positional SQL values in this row.
    pub fn values(&self) -> &[SqlValue] {
        &self.values
    }

    /// Number of columns/values in this row.
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Returns `true` if this row has no values.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Look up a value by zero-based column index.
    pub fn get(&self, idx: usize) -> Option<&SqlValue> {
        self.values.get(idx)
    }

    /// Look up a value by column name (exact match first, then ASCII case-insensitive).
    pub fn by_name(&self, name: &str) -> Option<&SqlValue> {
        if let Some(pos) = self.columns.iter().position(|c| c == name) {
            return self.values.get(pos);
        }
        let pos = self
            .columns
            .iter()
            .position(|c| c.eq_ignore_ascii_case(name))?;
        self.values.get(pos)
    }

    /// Return `true` if column `idx` is `SqlValue::Null`.
    pub fn is_null(&self, idx: usize) -> bool {
        matches!(self.values.get(idx), Some(SqlValue::Null))
    }

    /// Return column `idx` as `i64` if it is `SqlValue::Int`.
    pub fn get_i64(&self, idx: usize) -> Option<i64> {
        match self.values.get(idx) {
            Some(SqlValue::Int(v)) => Some(*v),
            _ => None,
        }
    }

    /// Return column `idx` as `f64` if it is `SqlValue::Real`.
    pub fn get_f64(&self, idx: usize) -> Option<f64> {
        match self.values.get(idx) {
            Some(SqlValue::Real(v)) => Some(*v),
            _ => None,
        }
    }

    /// Return column `idx` as `&str` if it is `SqlValue::Text`.
    pub fn get_str(&self, idx: usize) -> Option<&str> {
        match self.values.get(idx) {
            Some(SqlValue::Text(s)) => Some(s.as_str()),
            _ => None,
        }
    }

    /// Return column `idx` as `&[u8]` if it is `SqlValue::Blob`.
    pub fn get_bytes(&self, idx: usize) -> Option<&[u8]> {
        match self.values.get(idx) {
            Some(SqlValue::Blob(b)) => Some(b.as_slice()),
            _ => None,
        }
    }

    /// Consume the row and return its raw values.
    pub fn into_values(self) -> Vec<SqlValue> {
        self.values
    }
}

/// Result of a single SQL write (`Exec`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecResult {
    pub rows_affected: u64,
    pub last_insert_rowid: i64,
}

/// Result of a batched SQL write (`ExecBatch`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchResult {
    pub results: Vec<BatchStmtResult>,
    pub tx_seq: u64,
}

/// Result of a shard split (`Split`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SplitResult {
    pub left_shard_id: u64,
    pub right_shard_id: u64,
    pub route_epoch: u64,
}

/// Result of a shard compaction (`Compact`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactResult {
    pub files_compacted: u64,
    pub bytes_rewritten: u64,
}

/// Outbox queue status and applied watermarks for a shard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxStatus {
    pub pending_count: u64,
    pub max_outbox_seq: u64,
    pub watermarks: Vec<OutboxWatermark>,
}

/// Node health summary reported by `RpcRequest::Health`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthInfo {
    pub node_id: u64,
    pub shard_count: u32,
    pub uptime: Duration,
    pub status: String,
}

/// Result of one statement/savepoint step inside an interactive transaction.
#[derive(Debug, Clone)]
pub struct TxStepResult {
    pub rows_affected: u64,
    pub columns: Arc<[String]>,
    pub rows: Vec<Row>,
}

/// Result of a raw LSM range scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanRangeResult {
    pub pairs: Vec<KvPair>,
    pub has_more: bool,
}

/// Result of a distinct-prefix skip scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkipScanResult {
    pub prefixes: Vec<Vec<u8>>,
    pub has_more: bool,
}

/// Result of draining a node across all lanes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DrainResult {
    pub drained_shards: u32,
    pub ok: bool,
}

/// Result of a session-level `Hello` handshake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HelloInfo {
    pub authenticated: bool,
    pub capabilities: u32,
    pub expires_at_ms: u64,
}

/// Single page returned by `SyncRoutes`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncRoutesPage {
    pub routes: Vec<ShardRouteInfo>,
    pub latest_route_epoch: u64,
    pub next_route_epoch: u64,
    pub next_after_shard_id: u64,
    pub has_more: bool,
    pub table_groups: Vec<TableGroupInfo>,
}

pub(crate) fn rows_from_proto(
    columns: Vec<String>,
    raw_rows: Vec<SqlRow>,
) -> (Arc<[String]>, Vec<Row>) {
    let cols: Arc<[String]> = Arc::from(columns);
    let mut rows = Vec::with_capacity(raw_rows.len());
    for raw in raw_rows {
        rows.push(Row::new(Arc::clone(&cols), raw.values));
    }
    (cols, rows)
}

/// Stateful accumulator draining paginated [`QueryResult`] pages while
/// enforcing cycle-free cursor advancement and sharing one `Arc<[String]>`.
pub(crate) struct QueryPageAccumulator {
    cursor: Vec<u8>,
    seen_cursors: HashSet<Vec<u8>>,
    columns: Option<Arc<[String]>>,
    rows: Vec<Row>,
}

impl QueryPageAccumulator {
    pub(crate) fn new() -> Self {
        let mut seen_cursors = HashSet::new();
        seen_cursors.insert(Vec::new());
        Self {
            cursor: Vec::new(),
            seen_cursors,
            columns: None,
            rows: Vec::new(),
        }
    }

    pub(crate) fn cursor(&self) -> &[u8] {
        &self.cursor
    }

    /// Append one page. Returns `Ok(Some(result))` when finished, or `Ok(None)`
    /// when another page must be fetched using [`Self::cursor`].
    pub(crate) fn push_page(
        &mut self,
        page: QueryResult,
    ) -> Result<Option<QueryResult>, DbClientError> {
        let shared_cols = match &self.columns {
            Some(existing) => Arc::clone(existing),
            None => {
                let first = Arc::clone(&page.columns);
                self.columns = Some(Arc::clone(&first));
                first
            }
        };
        for row in page.rows {
            if Arc::ptr_eq(row.columns(), &shared_cols) {
                self.rows.push(row);
            } else {
                self.rows
                    .push(Row::new(Arc::clone(&shared_cols), row.into_values()));
            }
        }
        if !page.has_more {
            return Ok(Some(QueryResult {
                columns: self.columns.take().unwrap_or_else(|| Arc::from(Vec::new())),
                rows: std::mem::take(&mut self.rows),
                next_cursor: Vec::new(),
                has_more: false,
            }));
        }
        if page.next_cursor.is_empty() || !self.seen_cursors.insert(page.next_cursor.clone()) {
            return Err(DbClientError::Protocol(
                "query pagination cursor did not advance or cycled with has_more=true".to_string(),
            ));
        }
        self.cursor = page.next_cursor;
        Ok(None)
    }
}

pub(crate) fn decode_health(resp: RpcResponse) -> Result<HealthInfo, DbClientError> {
    match resp {
        RpcResponse::Health {
            node_id,
            shard_count,
            uptime_ms,
            status,
        } => Ok(HealthInfo {
            node_id,
            shard_count,
            uptime: Duration::from_millis(uptime_ms),
            status,
        }),
        RpcResponse::Error(err) => Err(DbClientError::from_rpc_error(err)),
        other => Err(DbClientError::Protocol(format!(
            "expected Health response, got {other:?}"
        ))),
    }
}

pub(crate) fn decode_sync_routes(resp: RpcResponse) -> Result<SyncRoutesPage, DbClientError> {
    match resp {
        RpcResponse::SyncRoutes {
            routes,
            latest_route_epoch,
            next_route_epoch,
            next_after_shard_id,
            has_more,
            table_groups,
        } => Ok(SyncRoutesPage {
            routes,
            latest_route_epoch,
            next_route_epoch,
            next_after_shard_id,
            has_more,
            table_groups,
        }),
        RpcResponse::Error(err) => Err(DbClientError::from_rpc_error(err)),
        other => Err(DbClientError::Protocol(format!(
            "expected SyncRoutes response, got {other:?}"
        ))),
    }
}

pub(crate) fn decode_exec(resp: RpcResponse) -> Result<ExecResult, DbClientError> {
    match resp {
        RpcResponse::Exec {
            rows_affected,
            last_insert_rowid,
        } => Ok(ExecResult {
            rows_affected,
            last_insert_rowid,
        }),
        RpcResponse::Error(err) => Err(DbClientError::from_rpc_error(err)),
        other => Err(DbClientError::Protocol(format!(
            "expected Exec response, got {other:?}"
        ))),
    }
}

pub(crate) fn decode_exec_batch(resp: RpcResponse) -> Result<BatchResult, DbClientError> {
    match resp {
        RpcResponse::ExecBatch { results, tx_seq } => Ok(BatchResult { results, tx_seq }),
        RpcResponse::Error(err) => Err(DbClientError::from_rpc_error(err)),
        other => Err(DbClientError::Protocol(format!(
            "expected ExecBatch response, got {other:?}"
        ))),
    }
}

pub(crate) fn decode_query(resp: RpcResponse) -> Result<QueryResult, DbClientError> {
    match resp {
        RpcResponse::Query {
            columns,
            rows,
            next_cursor,
            has_more,
        } => {
            let (columns, rows) = rows_from_proto(columns, rows);
            Ok(QueryResult {
                columns,
                rows,
                next_cursor,
                has_more,
            })
        }
        RpcResponse::Error(err) => Err(DbClientError::from_rpc_error(err)),
        other => Err(DbClientError::Protocol(format!(
            "expected Query response, got {other:?}"
        ))),
    }
}

pub(crate) fn decode_ddl(resp: RpcResponse) -> Result<u64, DbClientError> {
    match resp {
        RpcResponse::Ddl { schema_version } => Ok(schema_version),
        RpcResponse::Error(err) => Err(DbClientError::from_rpc_error(err)),
        other => Err(DbClientError::Protocol(format!(
            "expected Ddl response, got {other:?}"
        ))),
    }
}

pub(crate) fn decode_tx_begin(resp: RpcResponse) -> Result<(u64, u64), DbClientError> {
    match resp {
        RpcResponse::TxBegin {
            tx_id,
            expires_at_ms,
        } => Ok((tx_id, expires_at_ms)),
        RpcResponse::Error(err) => Err(DbClientError::from_rpc_error(err)),
        other => Err(DbClientError::Protocol(format!(
            "expected TxBegin response, got {other:?}"
        ))),
    }
}

pub(crate) fn decode_tx_step(resp: RpcResponse) -> Result<TxStepResult, DbClientError> {
    match resp {
        RpcResponse::TxStep {
            rows_affected,
            columns,
            rows,
        } => {
            let (columns, rows) = rows_from_proto(columns, rows);
            Ok(TxStepResult {
                rows_affected,
                columns,
                rows,
            })
        }
        RpcResponse::Error(err) => Err(DbClientError::from_rpc_error(err)),
        other => Err(DbClientError::Protocol(format!(
            "expected TxStep response, got {other:?}"
        ))),
    }
}

pub(crate) fn decode_tx_commit(resp: RpcResponse) -> Result<u64, DbClientError> {
    match resp {
        RpcResponse::TxCommit { committed_seq } => Ok(committed_seq),
        RpcResponse::Error(err) => Err(DbClientError::from_rpc_error(err)),
        other => Err(DbClientError::Protocol(format!(
            "expected TxCommit response, got {other:?}"
        ))),
    }
}

pub(crate) fn decode_tx_rollback(resp: RpcResponse) -> Result<(), DbClientError> {
    match resp {
        RpcResponse::TxRollback => Ok(()),
        RpcResponse::Error(err) => Err(DbClientError::from_rpc_error(err)),
        other => Err(DbClientError::Protocol(format!(
            "expected TxRollback response, got {other:?}"
        ))),
    }
}

pub(crate) fn decode_split(resp: RpcResponse) -> Result<SplitResult, DbClientError> {
    match resp {
        RpcResponse::Split {
            left_shard_id,
            right_shard_id,
            route_epoch,
        } => Ok(SplitResult {
            left_shard_id,
            right_shard_id,
            route_epoch,
        }),
        RpcResponse::Error(err) => Err(DbClientError::from_rpc_error(err)),
        other => Err(DbClientError::Protocol(format!(
            "expected Split response, got {other:?}"
        ))),
    }
}

pub(crate) fn decode_compact(resp: RpcResponse) -> Result<CompactResult, DbClientError> {
    match resp {
        RpcResponse::Compact {
            files_compacted,
            bytes_rewritten,
        } => Ok(CompactResult {
            files_compacted,
            bytes_rewritten,
        }),
        RpcResponse::Error(err) => Err(DbClientError::from_rpc_error(err)),
        other => Err(DbClientError::Protocol(format!(
            "expected Compact response, got {other:?}"
        ))),
    }
}

pub(crate) fn decode_scan_range(resp: RpcResponse) -> Result<ScanRangeResult, DbClientError> {
    match resp {
        RpcResponse::ScanRange { pairs, has_more } => Ok(ScanRangeResult { pairs, has_more }),
        RpcResponse::Error(err) => Err(DbClientError::from_rpc_error(err)),
        other => Err(DbClientError::Protocol(format!(
            "expected ScanRange response, got {other:?}"
        ))),
    }
}

pub(crate) fn decode_skip_scan_prefixes(resp: RpcResponse) -> Result<SkipScanResult, DbClientError> {
    match resp {
        RpcResponse::SkipScanPrefixes { prefixes, has_more } => {
            Ok(SkipScanResult { prefixes, has_more })
        }
        RpcResponse::Error(err) => Err(DbClientError::from_rpc_error(err)),
        other => Err(DbClientError::Protocol(format!(
            "expected SkipScanPrefixes response, got {other:?}"
        ))),
    }
}

pub(crate) fn decode_query_outbox(resp: RpcResponse) -> Result<OutboxStatus, DbClientError> {
    match resp {
        RpcResponse::QueryOutbox {
            pending_count,
            max_outbox_seq,
            watermarks,
        } => Ok(OutboxStatus {
            pending_count,
            max_outbox_seq,
            watermarks,
        }),
        RpcResponse::Error(err) => Err(DbClientError::from_rpc_error(err)),
        other => Err(DbClientError::Protocol(format!(
            "expected QueryOutbox response, got {other:?}"
        ))),
    }
}

pub(crate) fn decode_temp_pin(resp: RpcResponse) -> Result<u64, DbClientError> {
    match resp {
        RpcResponse::TempPin { expires_at_ms } => Ok(expires_at_ms),
        RpcResponse::Error(err) => Err(DbClientError::from_rpc_error(err)),
        other => Err(DbClientError::Protocol(format!(
            "expected TempPin response, got {other:?}"
        ))),
    }
}

pub(crate) fn decode_drain(resp: RpcResponse) -> Result<DrainResult, DbClientError> {
    match resp {
        RpcResponse::Drain { drained_shards, ok } => Ok(DrainResult { drained_shards, ok }),
        RpcResponse::Error(err) => Err(DbClientError::from_rpc_error(err)),
        other => Err(DbClientError::Protocol(format!(
            "expected Drain response, got {other:?}"
        ))),
    }
}

pub(crate) fn decode_hello(resp: RpcResponse) -> Result<HelloInfo, DbClientError> {
    match resp {
        RpcResponse::Hello {
            authenticated,
            capabilities,
            expires_at_ms,
        } => Ok(HelloInfo {
            authenticated,
            capabilities,
            expires_at_ms,
        }),
        RpcResponse::Error(err) => Err(DbClientError::from_rpc_error(err)),
        other => Err(DbClientError::Protocol(format!(
            "expected Hello response, got {other:?}"
        ))),
    }
}
