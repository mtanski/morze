//! Backend abstraction, embedded `LocalBackend`, persistence, and output formatters.

use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

use morzedb_client::{InteractiveTx, MorzeDb, MorzeDbError, Row, ShardRouteInfo, SqlValue};
use morzedb_sql::ddl::{parse_statements, MorzeStmt};
use morzedb_sql::{ExecResult, LocalTablet, QueryCell, ShardStrategy, TablePlacement};
use morzedb_turso_lsm::memcmp::KeyCol;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as JsonValue};

/// Output formatting mode for query results.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OutputMode {
    #[default]
    Table,
    Json,
    Csv,
}

impl FromStr for OutputMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "table" => Ok(Self::Table),
            "json" => Ok(Self::Json),
            "csv" => Ok(Self::Csv),
            other => Err(format!(
                "invalid output mode '{other}': expected table, json, or csv"
            )),
        }
    }
}

impl fmt::Display for OutputMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Table => f.write_str("table"),
            Self::Json => f.write_str("json"),
            Self::Csv => f.write_str("csv"),
        }
    }
}

/// Tabular result set with column headers and stringified cell values.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct QueryTable {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
    #[serde(skip)]
    pub typed_rows: Option<Vec<Vec<SqlValue>>>,
}

impl QueryTable {
    pub fn new(columns: Vec<String>, rows: Vec<Vec<String>>) -> Self {
        Self {
            columns,
            rows,
            typed_rows: None,
        }
    }

    pub fn with_typed_rows(
        columns: Vec<String>,
        rows: Vec<Vec<String>>,
        typed_rows: Vec<Vec<SqlValue>>,
    ) -> Self {
        Self {
            columns,
            rows,
            typed_rows: Some(typed_rows),
        }
    }
}

/// Result produced by executing SQL or a slash command against a [`CliBackend`].
#[derive(Debug, Clone, PartialEq)]
pub enum CliResult {
    Rows(QueryTable),
    Message(String),
}

/// Abstract CLI backend so embedded `--local` and cluster `--anchor` modes
/// share the same REPL, slash commands, and formatters.
pub trait CliBackend {
    fn execute_sql(&mut self, sql: &str) -> Result<Vec<CliResult>, String>;
    fn list_groups(&self) -> Result<CliResult, String>;
    fn list_tables(&self) -> Result<CliResult, String>;
    fn show_schema(&self, group: Option<&str>) -> Result<CliResult, String>;
    fn list_shards(&self, group: Option<&str>) -> Result<CliResult, String>;
    fn explain_route(&self, group: &str, key: &str) -> Result<CliResult, String>;
    fn split_shard(&mut self, shard_id: u64, key: &str) -> Result<CliResult, String>;
    fn compact_shard(&mut self, shard_id: u64, rewrite_clamped: bool) -> Result<CliResult, String>;

    fn compact_shard_with_options(
        &mut self,
        shard_id: u64,
        _cf_id: Option<u32>,
        _major: bool,
        rewrite_clamped: bool,
    ) -> Result<CliResult, String> {
        self.compact_shard(shard_id, rewrite_clamped)
    }

    fn use_route(&mut self, _group: &str, _key: &str) -> Result<CliResult, String> {
        Err("\\use is only supported in cluster mode (--anchor or --cnode-anchor)".to_string())
    }

    fn use_shard(&mut self, _shard_id: u64) -> Result<CliResult, String> {
        Err("\\shard is only supported in cluster mode (--anchor or --cnode-anchor)".to_string())
    }

    fn scan_range(
        &self,
        _group: &str,
        _lo: &str,
        _hi: &str,
        _limit: u32,
    ) -> Result<CliResult, String> {
        Err("\\scan is only supported in cluster mode (--anchor or --cnode-anchor)".to_string())
    }

    fn scan_range_cf(
        &self,
        group: &str,
        _cf_id: u32,
        lo: &str,
        hi: &str,
        limit: u32,
    ) -> Result<CliResult, String> {
        self.scan_range(group, lo, hi, limit)
    }

    fn skip_scan(
        &self,
        _group: &str,
        _prefix_len: u32,
        _start: &str,
        _limit: u32,
    ) -> Result<CliResult, String> {
        Err("\\skipscan is only supported in cluster mode (--anchor or --cnode-anchor)".to_string())
    }

    fn skip_scan_cf(
        &self,
        group: &str,
        _cf_id: u32,
        prefix_len: u32,
        start: &str,
        limit: u32,
    ) -> Result<CliResult, String> {
        self.skip_scan(group, prefix_len, start, limit)
    }

    fn health(&self) -> Result<CliResult, String> {
        Ok(CliResult::Message(
            "not applicable in --local mode".to_string(),
        ))
    }

    fn stats(&self) -> Result<CliResult, String> {
        self.health()
    }

    fn outbox(&self, _shard_id: Option<u64>) -> Result<CliResult, String> {
        Ok(CliResult::Message(
            "not applicable in --local mode".to_string(),
        ))
    }

    fn fsck(&self) -> Result<CliResult, String> {
        Ok(CliResult::Message(
            "not applicable in --local mode".to_string(),
        ))
    }
}

/// Format a [`CliResult`] according to `mode`.
pub fn format_result(result: &CliResult, mode: OutputMode) -> String {
    format_result_with_options(result, mode, false)
}

/// Format a [`CliResult`] according to `mode` and optional expanded vertical display.
pub fn format_result_with_options(
    result: &CliResult,
    mode: OutputMode,
    expanded: bool,
) -> String {
    match result {
        CliResult::Rows(table) => match mode {
            OutputMode::Table if expanded => format_expanded(table),
            OutputMode::Table => format_table(table),
            OutputMode::Json => format_json(table),
            OutputMode::Csv => format_csv(table),
        },
        CliResult::Message(msg) => msg.clone(),
    }
}

/// Format a [`QueryTable`] in expanded vertical mode (`\x`).
pub fn format_expanded(table: &QueryTable) -> String {
    if table.rows.is_empty() {
        return "(0 rows)".to_string();
    }
    let key_width = table
        .columns
        .iter()
        .map(|c| sanitize_table_cell(c).chars().count())
        .max()
        .unwrap_or(0);
    let mut out = String::new();
    for (r_idx, row) in table.rows.iter().enumerate() {
        out.push_str(&format!("-[ RECORD {} ]-\n", r_idx + 1));
        for (c_idx, col) in table.columns.iter().enumerate() {
            let col_s = sanitize_table_cell(col);
            let val_s = row
                .get(c_idx)
                .map(|v| sanitize_table_cell(v))
                .unwrap_or_default();
            out.push_str(&col_s);
            for _ in col_s.chars().count()..key_width {
                out.push(' ');
            }
            out.push_str(" | ");
            out.push_str(&val_s);
            out.push('\n');
        }
    }
    out.trim_end_matches('\n').to_string()
}

fn sanitize_table_cell(cell: &str) -> String {
    if !cell.contains(['\n', '\r']) {
        return cell.to_string();
    }
    let mut out = String::with_capacity(cell.len());
    let mut chars = cell.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '\r' => {
                if chars.peek() == Some(&'\n') {
                    let _ = chars.next();
                }
                out.push(' ');
            }
            '\n' => out.push(' '),
            other => out.push(other),
        }
    }
    out
}

/// Format a [`QueryTable`] as an aligned ASCII-bordered table.
pub fn format_table(table: &QueryTable) -> String {
    if table.columns.is_empty() {
        return "(0 rows)".to_string();
    }
    let col_count = table.columns.len();
    let cols: Vec<String> = table
        .columns
        .iter()
        .map(|c| sanitize_table_cell(c))
        .collect();
    let rows: Vec<Vec<String>> = table
        .rows
        .iter()
        .map(|r| r.iter().map(|c| sanitize_table_cell(c)).collect())
        .collect();
    let mut widths: Vec<usize> = cols.iter().map(|c| c.chars().count()).collect();
    for row in &rows {
        for (i, cell) in row.iter().enumerate().take(col_count) {
            let w = cell.chars().count();
            if w > widths[i] {
                widths[i] = w;
            }
        }
    }

    let mut out = String::new();
    push_border(&mut out, &widths);
    push_row(&mut out, &cols, &widths);
    push_border(&mut out, &widths);
    for row in &rows {
        push_row(&mut out, row, &widths);
    }
    push_border(&mut out, &widths);
    out.push_str(&format!(
        "({} {})",
        table.rows.len(),
        if table.rows.len() == 1 { "row" } else { "rows" }
    ));
    out
}

fn push_border(out: &mut String, widths: &[usize]) {
    out.push('+');
    for w in widths {
        for _ in 0..(*w + 2) {
            out.push('-');
        }
        out.push('+');
    }
    out.push('\n');
}

fn push_row(out: &mut String, cells: &[String], widths: &[usize]) {
    out.push('|');
    for (i, w) in widths.iter().enumerate() {
        let cell = cells.get(i).map(|s| s.as_str()).unwrap_or("");
        out.push(' ');
        out.push_str(cell);
        for _ in cell.chars().count()..*w {
            out.push(' ');
        }
        out.push_str(" |");
    }
    out.push('\n');
}

/// Format a [`QueryTable`] as a pretty-printed JSON array of objects using
/// native JSON types (`null`, numbers, strings).
pub fn format_json(table: &QueryTable) -> String {
    let mut arr = Vec::with_capacity(table.rows.len());
    for (row_idx, row) in table.rows.iter().enumerate() {
        let mut obj = Map::with_capacity(table.columns.len());
        let typed_row = table.typed_rows.as_ref().and_then(|rows| rows.get(row_idx));
        for (i, col) in table.columns.iter().enumerate() {
            let json_val = if let Some(val) = typed_row.and_then(|r| r.get(i)) {
                sql_value_to_json(val)
            } else {
                let raw = row.get(i).map(String::as_str).unwrap_or("");
                cell_string_to_json(raw)
            };
            obj.insert(col.clone(), json_val);
        }
        arr.push(JsonValue::Object(obj));
    }
    serde_json::to_string_pretty(&arr).unwrap_or_else(|_| "[]".to_string())
}

fn sql_value_to_json(val: &SqlValue) -> JsonValue {
    match val {
        SqlValue::Null => JsonValue::Null,
        SqlValue::Int(i) => JsonValue::Number((*i).into()),
        SqlValue::Real(f) => serde_json::Number::from_f64(*f)
            .map(JsonValue::Number)
            .unwrap_or_else(|| JsonValue::String(f.to_string())),
        SqlValue::Text(s) => JsonValue::String(s.clone()),
        SqlValue::Blob(b) => JsonValue::String(format!("0x{}", encode_hex(b))),
    }
}

fn cell_string_to_json(raw: &str) -> JsonValue {
    if raw == "NULL" {
        return JsonValue::Null;
    }
    if let Ok(i) = raw.parse::<i64>() {
        return JsonValue::Number(i.into());
    }
    if raw.contains(['.', 'e', 'E']) {
        if let Ok(f) = raw.parse::<f64>() {
            if let Some(n) = serde_json::Number::from_f64(f) {
                return JsonValue::Number(n);
            }
        }
    }
    JsonValue::String(raw.to_string())
}

/// Format a [`QueryTable`] as RFC 4180 CSV with proper quote/comma/newline escaping.
pub fn format_csv(table: &QueryTable) -> String {
    let mut out = String::new();
    push_csv_line(&mut out, &table.columns);
    for row in &table.rows {
        push_csv_line(&mut out, row);
    }
    out.trim_end_matches('\n').to_string()
}

fn push_csv_line(out: &mut String, cells: &[String]) {
    for (i, cell) in cells.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        if needs_csv_quote(cell) {
            out.push('"');
            for ch in cell.chars() {
                if ch == '"' {
                    out.push('"');
                }
                out.push(ch);
            }
            out.push('"');
        } else {
            out.push_str(cell);
        }
    }
    out.push('\n');
}

fn needs_csv_quote(s: &str) -> bool {
    s.contains([',', '"', '\n', '\r'])
}

/// Persisted metadata for a local shard range inside `<data_dir>/shards.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalShardMeta {
    pub shard_id: u64,
    pub group: String,
    pub lower_bound_hex: String,
    pub upper_bound_hex: String,
    pub sst_count: usize,
    pub clamped_sst_count: usize,
    pub size_bytes: u64,
    pub compactions: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct ShardState {
    next_shard_id: u64,
    shards: Vec<LocalShardMeta>,
}

impl ShardState {
    fn new() -> Self {
        Self {
            next_shard_id: 1,
            shards: Vec::new(),
        }
    }

    fn ensure_group(&mut self, group: &str) {
        if !self.shards.iter().any(|s| s.group == group) {
            let shard_id = self.alloc_id();
            self.shards.push(LocalShardMeta {
                shard_id,
                group: group.to_string(),
                lower_bound_hex: String::new(),
                upper_bound_hex: String::new(),
                sst_count: 0,
                clamped_sst_count: 0,
                size_bytes: 0,
                compactions: 0,
            });
        }
    }

    fn alloc_id(&mut self) -> u64 {
        if self.next_shard_id == 0 {
            self.next_shard_id = 1;
        }
        let id = self.next_shard_id;
        self.next_shard_id += 1;
        id
    }
}

/// Embedded local backend wrapping [`LocalTablet`] with persistent catalog,
/// shard metadata, and committed SQL WAL under `<data_dir>`.
pub struct LocalBackend {
    data_dir: PathBuf,
    tablet: LocalTablet,
    shard_state: ShardState,
    in_txn: bool,
    pending_txn_sql: Vec<String>,
    savepoints: Vec<(String, usize)>,
}

impl LocalBackend {
    /// Open or initialize a local embedded database at `data_dir`.
    pub fn open(data_dir: impl AsRef<Path>) -> Result<Self, String> {
        let dir = data_dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)
            .map_err(|e| format!("failed to create data directory '{}': {e}", dir.display()))?;

        let shard_state = load_shard_state(&dir)?;
        let mut backend = Self {
            data_dir: dir,
            tablet: LocalTablet::new(Default::default()),
            shard_state,
            in_txn: false,
            pending_txn_sql: Vec::new(),
            savepoints: Vec::new(),
        };
        backend.replay_wal()?;
        backend.sync_groups_to_shards();
        backend.persist_metadata()?;
        Ok(backend)
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    pub fn history_path(&self) -> PathBuf {
        self.data_dir.join(".morzedb_history")
    }

    fn wal_path(&self) -> PathBuf {
        self.data_dir.join("sql.wal")
    }

    fn catalog_path(&self) -> PathBuf {
        self.data_dir.join("catalog.json")
    }

    fn shards_path(&self) -> PathBuf {
        self.data_dir.join("shards.json")
    }

    fn replay_wal(&mut self) -> Result<(), String> {
        let wal_path = self.wal_path();
        if !wal_path.exists() {
            return Ok(());
        }
        let file = File::open(&wal_path)
            .map_err(|e| format!("failed to open WAL '{}': {e}", wal_path.display()))?;
        let reader = BufReader::new(file);
        for (line_no, line_res) in reader.lines().enumerate() {
            let line = line_res
                .map_err(|e| format!("failed reading WAL line {}: {e}", line_no + 1))?;
            if line.trim().is_empty() {
                continue;
            }
            let stmt: String = serde_json::from_str(&line)
                .map_err(|e| format!("corrupt WAL entry at line {}: {e}", line_no + 1))?;
            self.tablet
                .execute_sql(&stmt)
                .map_err(|e| format!("WAL replay failed at line {}: {e}", line_no + 1))?;
        }
        Ok(())
    }

    fn append_wal(&self, statements: &[String]) -> Result<(), String> {
        if statements.is_empty() {
            return Ok(());
        }
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.wal_path())
            .map_err(|e| format!("failed to open WAL for append: {e}"))?;
        for stmt in statements {
            let encoded = serde_json::to_string(stmt)
                .map_err(|e| format!("failed to encode WAL entry: {e}"))?;
            writeln!(file, "{encoded}")
                .map_err(|e| format!("failed to write WAL entry: {e}"))?;
        }
        file.flush()
            .map_err(|e| format!("failed to flush WAL: {e}"))?;
        file.sync_all()
            .map_err(|e| format!("failed to sync WAL: {e}"))?;
        Ok(())
    }

    fn persist_metadata(&self) -> Result<(), String> {
        let catalog_bytes = serde_json::to_vec_pretty(self.tablet.catalog())
            .map_err(|e| format!("failed to serialize catalog: {e}"))?;
        atomic_write(&self.catalog_path(), &catalog_bytes)?;

        let shard_bytes = serde_json::to_vec_pretty(&self.shard_state)
            .map_err(|e| format!("failed to serialize shard state: {e}"))?;
        atomic_write(&self.shards_path(), &shard_bytes)?;
        Ok(())
    }

    fn sync_groups_to_shards(&mut self) {
        let group_names: Vec<String> = self
            .tablet
            .catalog()
            .groups()
            .map(|g| g.name.clone())
            .collect();
        for g in group_names {
            self.shard_state.ensure_group(&g);
        }
    }

    fn refresh_shard_lsm_stats(&mut self, group: &str) {
        let cf_ids: Vec<u32> = self
            .tablet
            .catalog()
            .get_group(group)
            .map(|g| {
                let mut ids: Vec<u32> = g.tables.values().map(|t| t.cf_id).collect();
                ids.sort_unstable();
                ids.dedup();
                ids
            })
            .unwrap_or_default();

        let manifest = self.tablet.lsm().manifest();
        for shard in self.shard_state.shards.iter_mut().filter(|s| s.group == group) {
            let lo = decode_hex(&shard.lower_bound_hex).unwrap_or_default();
            let hi = decode_hex(&shard.upper_bound_hex).unwrap_or_default();
            let mut sst_count = 0usize;
            let mut clamped_sst_count = 0usize;
            let mut size_bytes = 0u64;
            for &cf_id in &cf_ids {
                if let Some(levels) = manifest.cf_levels(cf_id) {
                    for level in levels {
                        for sst in level {
                            if sst.is_empty_effective_range() {
                                continue;
                            }
                            if !lo.is_empty() {
                                if sst.max_key.as_slice() < lo.as_slice() {
                                    continue;
                                }
                                if sst.clamp_high.as_deref().is_some_and(|ch| ch <= lo.as_slice()) {
                                    continue;
                                }
                            }
                            if !hi.is_empty() && sst.effective_min() >= hi.as_slice() {
                                continue;
                            }
                            sst_count += 1;
                            if sst.clamp_low.is_some() || sst.clamp_high.is_some() || sst.shared {
                                clamped_sst_count += 1;
                            }
                            size_bytes = size_bytes.saturating_add(sst.size_bytes);
                        }
                    }
                }
            }
            shard.sst_count = sst_count;
            shard.clamped_sst_count = clamped_sst_count;
            shard.size_bytes = size_bytes;
        }
    }

    fn record_committed_or_buffered(&mut self, stmt_sql: &str) -> Result<(), String> {
        let upper = first_keywords(stmt_sql);
        let upper_refs: Vec<&str> = upper.iter().map(String::as_str).collect();
        match upper_refs.as_slice() {
            ["BEGIN", ..] => {
                self.in_txn = true;
                self.pending_txn_sql.clear();
                self.savepoints.clear();
                Ok(())
            }
            ["SAVEPOINT", name, ..] => {
                self.savepoints
                    .push(((*name).to_ascii_lowercase(), self.pending_txn_sql.len()));
                Ok(())
            }
            ["ROLLBACK", "TO", "SAVEPOINT", name, ..] | ["ROLLBACK", "TO", name, ..] => {
                let target = (*name).to_ascii_lowercase();
                if let Some(pos) = self.savepoints.iter().rposition(|(n, _)| n == &target) {
                    let saved_len = self.savepoints[pos].1;
                    self.pending_txn_sql.truncate(saved_len);
                    self.savepoints.truncate(pos + 1);
                }
                Ok(())
            }
            ["RELEASE", "SAVEPOINT", name, ..] | ["RELEASE", name, ..] => {
                let target = (*name).to_ascii_lowercase();
                if let Some(pos) = self.savepoints.iter().rposition(|(n, _)| n == &target) {
                    self.savepoints.truncate(pos);
                }
                if !self.in_txn && self.savepoints.is_empty() {
                    let buffered = std::mem::take(&mut self.pending_txn_sql);
                    self.append_wal(&buffered)?;
                }
                Ok(())
            }
            ["ROLLBACK", ..] => {
                self.in_txn = false;
                self.pending_txn_sql.clear();
                self.savepoints.clear();
                Ok(())
            }
            ["COMMIT", ..] | ["END", ..] => {
                let buffered = std::mem::take(&mut self.pending_txn_sql);
                self.savepoints.clear();
                self.in_txn = false;
                self.append_wal(&buffered)?;
                Ok(())
            }
            _ => {
                if self.in_txn || !self.savepoints.is_empty() {
                    self.pending_txn_sql.push(stmt_sql.to_string());
                    Ok(())
                } else {
                    self.append_wal(&[stmt_sql.to_string()])
                }
            }
        }
    }

    fn encode_routing_key(&self, group: &str, raw_key: &str) -> Result<Vec<u8>, String> {
        let trimmed = raw_key.trim();
        let was_quoted = (trimmed.starts_with('\'') && trimmed.ends_with('\'') && trimmed.len() >= 2)
            || (trimmed.starts_with('"') && trimmed.ends_with('"') && trimmed.len() >= 2);
        let unquoted = if was_quoted {
            &trimmed[1..trimmed.len() - 1]
        } else {
            trimmed
        };
        if !was_quoted {
            if let Ok(int_val) = unquoted.parse::<i64>() {
                return self
                    .tablet
                    .catalog()
                    .compute_partition_key(group, &[KeyCol::Int(int_val)])
                    .map_err(|e| e.to_string());
            }
        }
        self.tablet
            .catalog()
            .compute_partition_key(group, &[KeyCol::Text(unquoted)])
            .map_err(|e| e.to_string())
    }

    fn find_shard_for_key(&self, group: &str, key_bytes: &[u8]) -> Option<&LocalShardMeta> {
        self.shard_state.shards.iter().find(|s| {
            if s.group != group {
                return false;
            }
            let lo = decode_hex(&s.lower_bound_hex).unwrap_or_default();
            let hi = decode_hex(&s.upper_bound_hex).unwrap_or_default();
            let ge_lo = lo.is_empty() || key_bytes >= lo.as_slice();
            let lt_hi = hi.is_empty() || key_bytes < hi.as_slice();
            ge_lo && lt_hi
        })
    }
}

impl CliBackend for LocalBackend {
    fn execute_sql(&mut self, sql: &str) -> Result<Vec<CliResult>, String> {
        let raw_stmts = split_sql_statements(sql);
        let parsed = parse_statements(sql).map_err(|e| e.to_string())?;
        let mut results = Vec::with_capacity(parsed.len());

        for (idx, stmt) in parsed.into_iter().enumerate() {
            let raw_sql = raw_stmts
                .get(idx)
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .unwrap_or(sql.trim());
            match stmt {
                MorzeStmt::Sql(ref s) if is_query_sql(s) => {
                    let is_dml_returning = is_dml_returning_sql(s);
                    let (cols, cell_rows) = self
                        .tablet
                        .query_table_cells(s)
                        .map_err(|e| e.to_string())?;
                    if is_dml_returning {
                        self.record_committed_or_buffered(raw_sql)?;
                    }
                    let mut str_rows = Vec::with_capacity(cell_rows.len());
                    let mut typed_rows = Vec::with_capacity(cell_rows.len());
                    for row in cell_rows {
                        let mut srow = Vec::with_capacity(row.len());
                        let mut trow = Vec::with_capacity(row.len());
                        for cell in row {
                            let sql_val = match cell {
                                QueryCell::Null => SqlValue::Null,
                                QueryCell::Int(i) => SqlValue::Int(i),
                                QueryCell::Real(f) => SqlValue::Real(f),
                                QueryCell::Text(t) => SqlValue::Text(t),
                                QueryCell::Blob(b) => SqlValue::Blob(b),
                            };
                            srow.push(sql_value_to_string(&sql_val));
                            trow.push(sql_val);
                        }
                        str_rows.push(srow);
                        typed_rows.push(trow);
                    }
                    results.push(CliResult::Rows(QueryTable::with_typed_rows(
                        cols, str_rows, typed_rows,
                    )));
                }
                MorzeStmt::SplitAt(sp) => {
                    let target_group = sp
                        .target
                        .as_deref()
                        .ok_or_else(|| "SPLIT AT requires a target group name".to_string())?;
                    let split_key = sp
                        .split_keys
                        .first()
                        .ok_or_else(|| "SPLIT AT requires at least one split key".to_string())?;
                    let key_bytes = self.encode_routing_key(target_group, split_key)?;
                    let shard_id = self
                        .find_shard_for_key(target_group, &key_bytes)
                        .map(|s| s.shard_id)
                        .ok_or_else(|| {
                            format!("no shard found for group '{target_group}' covering key '{split_key}'")
                        })?;
                    results.push(self.split_shard(shard_id, split_key)?);
                }
                MorzeStmt::CompactShard(cs) => {
                    results.push(self.compact_shard(cs.shard_id, cs.rewrite_clamped)?);
                }
                MorzeStmt::CreateTableGroup(_)
                | MorzeStmt::CreateTable(_)
                | MorzeStmt::DropTable(_)
                | MorzeStmt::TruncateTable(_)
                    if self.in_txn || !self.savepoints.is_empty() =>
                {
                    return Err(
                        "DDL statements are not allowed inside an explicit transaction".to_string(),
                    );
                }
                _ => {
                    let exec_res = self
                        .tablet
                        .execute_sql(raw_sql)
                        .map_err(|e| e.to_string())?;
                    self.record_committed_or_buffered(raw_sql)?;
                    self.sync_groups_to_shards();
                    self.persist_metadata()?;
                    for r in exec_res {
                        match r {
                            ExecResult::Ok => {
                                results.push(CliResult::Message("OK".to_string()));
                            }
                            ExecResult::DroppedChunks(chunks) => {
                                results.push(CliResult::Message(format!(
                                    "OK (dropped {} chunk(s))",
                                    chunks.len()
                                )));
                            }
                            ExecResult::Rows(_) => {}
                            ExecResult::SplitRequested(_) | ExecResult::CompactRequested(_) => {}
                        }
                    }
                }
            }
        }
        Ok(results)
    }

    fn list_groups(&self) -> Result<CliResult, String> {
        let mut rows = Vec::new();
        for g in self.tablet.catalog().groups() {
            let strategy = match g.strategy {
                ShardStrategy::Hash => "HASH",
                ShardStrategy::Range => "RANGE",
                ShardStrategy::None => "NONE",
            };
            rows.push(vec![
                g.name.clone(),
                strategy.to_string(),
                g.schema_version.to_string(),
                g.tables.len().to_string(),
            ]);
        }
        Ok(CliResult::Rows(QueryTable::new(
            vec![
                "group".to_string(),
                "strategy".to_string(),
                "schema_version".to_string(),
                "tables".to_string(),
            ],
            rows,
        )))
    }

    fn list_tables(&self) -> Result<CliResult, String> {
        let mut rows = Vec::new();
        for g in self.tablet.catalog().groups() {
            for t in g.tables.values() {
                let (placement, parent) = match &t.placement {
                    TablePlacement::Inlined {
                        cf_id,
                        parent_table,
                        table_id,
                    } => (
                        format!("inlined (cf={cf_id}, id={table_id})"),
                        parent_table.clone(),
                    ),
                    TablePlacement::ColocatedCf { cf_id } => {
                        (format!("colocated_cf (cf={cf_id})"), "-".to_string())
                    }
                };
                rows.push(vec![t.name.clone(), g.name.clone(), placement, parent]);
            }
        }
        Ok(CliResult::Rows(QueryTable::new(
            vec![
                "table".to_string(),
                "group".to_string(),
                "placement".to_string(),
                "parent".to_string(),
            ],
            rows,
        )))
    }

    fn show_schema(&self, group: Option<&str>) -> Result<CliResult, String> {
        let mut lines = Vec::new();
        let groups: Vec<_> = if let Some(target) = group {
            let g = self
                .tablet
                .catalog()
                .get_group(target)
                .ok_or_else(|| format!("unknown table group '{target}'"))?;
            vec![g]
        } else {
            self.tablet.catalog().groups().collect()
        };

        for g in groups {
            let strategy = match g.strategy {
                ShardStrategy::Hash => "HASH",
                ShardStrategy::Range => "RANGE",
                ShardStrategy::None => "NONE",
            };
            lines.push(format!(
                "CREATE TABLE GROUP {} SHARD BY {strategy};",
                g.name
            ));
            for t in g.tables.values() {
                lines.push(format!("{};", t.normalized_ddl.trim_end_matches(';')));
            }
        }

        if lines.is_empty() {
            Ok(CliResult::Message("(no schema defined)".to_string()))
        } else {
            Ok(CliResult::Message(lines.join("\n")))
        }
    }

    fn list_shards(&self, group: Option<&str>) -> Result<CliResult, String> {
        if let Some(target) = group {
            if self.tablet.catalog().get_group(target).is_none() {
                return Err(format!("unknown table group '{target}'"));
            }
        }
        let target_norm = group.map(|g| g.to_ascii_lowercase());
        let mut rows = Vec::new();
        for s in &self.shard_state.shards {
            if let Some(ref t) = target_norm {
                if s.group != *t {
                    continue;
                }
            }
            let lo = if s.lower_bound_hex.is_empty() {
                "-inf".to_string()
            } else {
                format!("0x{}", s.lower_bound_hex)
            };
            let hi = if s.upper_bound_hex.is_empty() {
                "+inf".to_string()
            } else {
                format!("0x{}", s.upper_bound_hex)
            };
            rows.push(vec![
                s.shard_id.to_string(),
                s.group.clone(),
                lo,
                hi,
                s.sst_count.to_string(),
                s.clamped_sst_count.to_string(),
                s.size_bytes.to_string(),
                s.compactions.to_string(),
            ]);
        }
        Ok(CliResult::Rows(QueryTable::new(
            vec![
                "shard_id".to_string(),
                "group".to_string(),
                "lower_bound".to_string(),
                "upper_bound".to_string(),
                "sst_count".to_string(),
                "clamped_ssts".to_string(),
                "size_bytes".to_string(),
                "compactions".to_string(),
            ],
            rows,
        )))
    }

    fn explain_route(&self, group: &str, key: &str) -> Result<CliResult, String> {
        let g = group.to_ascii_lowercase();
        let routing_key = self.encode_routing_key(&g, key)?;
        let routing_hex = encode_hex(&routing_key);
        let shard = self
            .find_shard_for_key(&g, &routing_key)
            .ok_or_else(|| format!("no shard found for group '{group}'"))?;
        Ok(CliResult::Rows(QueryTable::new(
            vec![
                "group".to_string(),
                "key".to_string(),
                "shard_id".to_string(),
                "routing_key_hex".to_string(),
            ],
            vec![vec![
                g,
                key.to_string(),
                shard.shard_id.to_string(),
                format!("0x{routing_hex}"),
            ]],
        )))
    }

    fn split_shard(&mut self, shard_id: u64, key: &str) -> Result<CliResult, String> {
        let pos = self
            .shard_state
            .shards
            .iter()
            .position(|s| s.shard_id == shard_id)
            .ok_or_else(|| format!("unknown shard_id {shard_id}"))?;
        let target = self.shard_state.shards[pos].clone();
        let split_bytes = self.encode_routing_key(&target.group, key)?;
        let split_hex = encode_hex(&split_bytes);

        let lo = decode_hex(&target.lower_bound_hex)?;
        let hi = decode_hex(&target.upper_bound_hex)?;
        if !lo.is_empty() && split_bytes <= lo {
            return Err(format!(
                "split key 0x{split_hex} must be greater than shard lower bound 0x{}",
                target.lower_bound_hex
            ));
        }
        if !hi.is_empty() && split_bytes >= hi {
            return Err(format!(
                "split key 0x{split_hex} must be less than shard upper bound 0x{}",
                target.upper_bound_hex
            ));
        }

        let (_, _, shared_chunks) = self
            .tablet
            .split_at(&split_bytes)
            .map_err(|e| e.to_string())?;

        let right_id = self.shard_state.alloc_id();
        let group_name = target.group.clone();
        let left = LocalShardMeta {
            shard_id: target.shard_id,
            group: target.group.clone(),
            lower_bound_hex: target.lower_bound_hex,
            upper_bound_hex: split_hex.clone(),
            sst_count: 0,
            clamped_sst_count: 0,
            size_bytes: 0,
            compactions: target.compactions,
        };
        let right = LocalShardMeta {
            shard_id: right_id,
            group: target.group,
            lower_bound_hex: split_hex.clone(),
            upper_bound_hex: target.upper_bound_hex,
            sst_count: 0,
            clamped_sst_count: 0,
            size_bytes: 0,
            compactions: target.compactions,
        };
        self.shard_state.shards[pos] = left;
        self.shard_state.shards.insert(pos + 1, right);
        self.refresh_shard_lsm_stats(&group_name);
        self.persist_metadata()?;

        Ok(CliResult::Message(format!(
            "split shard {shard_id} at 0x{split_hex} -> shards {shard_id}, {right_id} (shared_chunks={})",
            shared_chunks.len()
        )))
    }

    fn compact_shard(&mut self, shard_id: u64, rewrite_clamped: bool) -> Result<CliResult, String> {
        self.compact_shard_with_options(shard_id, None, false, rewrite_clamped)
    }

    fn compact_shard_with_options(
        &mut self,
        shard_id: u64,
        cf_id: Option<u32>,
        major: bool,
        rewrite_clamped: bool,
    ) -> Result<CliResult, String> {
        let pos = self
            .shard_state
            .shards
            .iter()
            .position(|s| s.shard_id == shard_id)
            .ok_or_else(|| format!("unknown shard_id {shard_id}"))?;
        let group = self.shard_state.shards[pos].group.clone();
        self.tablet.flush_all().map_err(|e| e.to_string())?;

        let cf_ids: Vec<u32> = if let Some(target_cf) = cf_id {
            vec![target_cf]
        } else {
            self.tablet
                .catalog()
                .get_group(&group)
                .map(|g| {
                    let mut ids: Vec<u32> = g.tables.values().map(|t| t.cf_id).collect();
                    ids.sort_unstable();
                    ids.dedup();
                    ids
                })
                .unwrap_or_default()
        };

        let mut jobs = 0usize;
        for cf in cf_ids {
            if self
                .tablet
                .compact_cf(cf, rewrite_clamped || major)
                .map_err(|e| e.to_string())?
            {
                jobs += 1;
            }
        }

        self.refresh_shard_lsm_stats(&group);
        self.shard_state.shards[pos].compactions += 1;
        self.persist_metadata()?;

        Ok(CliResult::Message(format!(
            "compacted shard {shard_id} (group={group}, major={major}, rewrite_clamped={rewrite_clamped}, jobs={jobs})"
        )))
    }

    fn stats(&self) -> Result<CliResult, String> {
        let groups = self.tablet.catalog().groups().count();
        let tables: usize = self
            .tablet
            .catalog()
            .groups()
            .map(|g| g.tables.len())
            .sum();
        let shards = self.shard_state.shards.len();
        let sst_count: usize = self.shard_state.shards.iter().map(|s| s.sst_count).sum();
        let clamped_ssts: usize = self
            .shard_state
            .shards
            .iter()
            .map(|s| s.clamped_sst_count)
            .sum();
        let size_bytes: u64 = self.shard_state.shards.iter().map(|s| s.size_bytes).sum();
        let compactions: u64 = self.shard_state.shards.iter().map(|s| s.compactions).sum();
        Ok(CliResult::Rows(QueryTable::new(
            vec!["metric".to_string(), "value".to_string()],
            vec![
                vec!["mode".to_string(), "local".to_string()],
                vec!["groups".to_string(), groups.to_string()],
                vec!["tables".to_string(), tables.to_string()],
                vec!["shards".to_string(), shards.to_string()],
                vec!["sst_count".to_string(), sst_count.to_string()],
                vec!["clamped_ssts".to_string(), clamped_ssts.to_string()],
                vec!["size_bytes".to_string(), size_bytes.to_string()],
                vec!["compactions".to_string(), compactions.to_string()],
            ],
        )))
    }

    fn fsck(&self) -> Result<CliResult, String> {
        let mut by_group: BTreeMap<&str, Vec<&LocalShardMeta>> = BTreeMap::new();
        for s in &self.shard_state.shards {
            by_group.entry(s.group.as_str()).or_default().push(s);
        }
        let mut rows = Vec::new();
        for (group, mut shards) in by_group {
            shards.sort_by(|a, b| a.lower_bound_hex.cmp(&b.lower_bound_hex));
            let status = check_local_shard_bounds(&shards);
            rows.push(vec![
                "shard_bounds".to_string(),
                group.to_string(),
                status.0,
                status.1,
            ]);
        }
        if rows.is_empty() {
            rows.push(vec![
                "shard_bounds".to_string(),
                "-".to_string(),
                "ok".to_string(),
                "no shards configured".to_string(),
            ]);
        }
        Ok(CliResult::Rows(QueryTable::new(
            vec![
                "check".to_string(),
                "scope".to_string(),
                "status".to_string(),
                "detail".to_string(),
            ],
            rows,
        )))
    }
}

fn check_local_shard_bounds(shards: &[&LocalShardMeta]) -> (String, String) {
    if shards.is_empty() {
        return ("ok".to_string(), "empty".to_string());
    }
    if !shards[0].lower_bound_hex.is_empty() {
        return (
            "error".to_string(),
            format!("first shard {} does not start at -inf", shards[0].shard_id),
        );
    }
    for pair in shards.windows(2) {
        let prev = pair[0];
        let cur = pair[1];
        if prev.upper_bound_hex.is_empty() || prev.upper_bound_hex != cur.lower_bound_hex {
            return (
                "error".to_string(),
                format!(
                    "gap or overlap between shard {} (hi='{}') and shard {} (lo='{}')",
                    prev.shard_id, prev.upper_bound_hex, cur.shard_id, cur.lower_bound_hex
                ),
            );
        }
    }
    let last = shards[shards.len() - 1];
    if !last.upper_bound_hex.is_empty() {
        return (
            "error".to_string(),
            format!("last shard {} does not end at +inf", last.shard_id),
        );
    }
    (
        "ok".to_string(),
        format!("{} contiguous shard(s)", shards.len()),
    )
}

const DEFAULT_CLUSTER_TX_TTL: Duration = Duration::from_secs(60);

/// Cluster backend backed by [`MorzeDb`], routing SQL, DDL, interactive
/// transactions, and admin commands over RPC to `dbnode` anchors.
pub struct ClusterBackend<'a> {
    db: &'a MorzeDb,
    anchor_addrs: Vec<String>,
    explicit_route: Option<(String, Vec<u8>)>,
    active_tx: Option<InteractiveTx<'a>>,
}

impl<'a> ClusterBackend<'a> {
    /// Wrap an already-connected [`MorzeDb`] client.
    pub fn new(db: &'a MorzeDb, anchor_addrs: Vec<String>) -> Self {
        Self {
            db,
            anchor_addrs,
            explicit_route: None,
            active_tx: None,
        }
    }

    /// Override the default group and routing key used for interactive transactions.
    pub fn with_active_route(mut self, group: &str, key: &[u8]) -> Self {
        self.explicit_route = Some((group.to_string(), key.to_vec()));
        self
    }

    pub fn anchor_addrs(&self) -> &[String] {
        &self.anchor_addrs
    }

    fn pick_active_route(&self) -> Result<ShardRouteInfo, String> {
        if let Some((ref group, ref key)) = self.explicit_route {
            return self.db.explain_route(group, key).map_err(|e| e.to_string());
        }
        let routes: Vec<ShardRouteInfo> = self
            .db
            .list_shards(None)
            .map_err(|e| e.to_string())?
            .into_iter()
            .filter(|r| r.shard_id != 0)
            .collect();
        if routes.is_empty() {
            return Err("no active shards available in cluster".to_string());
        }
        Ok(routes
            .iter()
            .find(|r| r.low_key.is_empty())
            .cloned()
            .unwrap_or_else(|| routes[0].clone()))
    }

    fn query_active_shard(&self, sql: &str) -> Result<QueryTable, String> {
        let route = self.pick_active_route()?;
        let group_str = route.group_id.to_string();
        let rows = self
            .db
            .partition(&group_str, &route.low_key)
            .query(sql, Vec::new())
            .map_err(|e| e.to_string())?;
        Ok(rows_to_query_table(&rows))
    }

    fn exec_active_shard(&self, sql: &str) -> Result<u64, String> {
        let route = self.pick_active_route()?;
        let group_str = route.group_id.to_string();
        self.db
            .partition(&group_str, &route.low_key)
            .exec(sql, Vec::new())
            .map_err(|e| e.to_string())
    }

    fn encode_cluster_routing_key(&self, key: &str) -> Result<Vec<u8>, String> {
        encode_cluster_routing_key_value(key)
    }
}

impl CliBackend for ClusterBackend<'_> {
    fn execute_sql(&mut self, sql: &str) -> Result<Vec<CliResult>, String> {
        let raw_stmts = split_sql_statements(sql);
        if raw_stmts.is_empty() {
            return Ok(Vec::new());
        }
        let mut results = Vec::with_capacity(raw_stmts.len());

        for raw_sql in raw_stmts {
            let trimmed = raw_sql.trim();
            if trimmed.is_empty() {
                continue;
            }
            let kw = first_keywords(trimmed);
            let kw_refs: Vec<&str> = kw.iter().map(String::as_str).collect();

            match kw_refs.as_slice() {
                ["BEGIN", ..] => {
                    if self.active_tx.is_some() {
                        return Err("a transaction is already active".to_string());
                    }
                    let (group_owned, key_owned) = match self.explicit_route {
                        Some((ref g, ref k)) => (g.clone(), k.clone()),
                        None => {
                            let route = self.pick_active_route()?;
                            (route.group_id.to_string(), route.low_key)
                        }
                    };
                    let tx = self
                        .db
                        .begin_tx(&group_owned, &key_owned, DEFAULT_CLUSTER_TX_TTL)
                        .map_err(|e| e.to_string())?;
                    self.active_tx = Some(tx);
                    results.push(CliResult::Message("OK".to_string()));
                }
                ["SAVEPOINT", name, ..] => {
                    let Some(tx) = self.active_tx.as_mut() else {
                        return Err("SAVEPOINT requires an active transaction".to_string());
                    };
                    let sp_name = name.to_ascii_lowercase();
                    tx.begin_savepoint(&sp_name).map_err(|e| e.to_string())?;
                    results.push(CliResult::Message("OK".to_string()));
                }
                ["ROLLBACK", "TO", "SAVEPOINT", name, ..] | ["ROLLBACK", "TO", name, ..] => {
                    let Some(tx) = self.active_tx.as_mut() else {
                        return Err("ROLLBACK TO requires an active transaction".to_string());
                    };
                    let sp_name = name.to_ascii_lowercase();
                    tx.rollback_to_savepoint(&sp_name)
                        .map_err(|e| e.to_string())?;
                    results.push(CliResult::Message("OK".to_string()));
                }
                ["RELEASE", "SAVEPOINT", name, ..] | ["RELEASE", name, ..] => {
                    let Some(tx) = self.active_tx.as_mut() else {
                        return Err("RELEASE SAVEPOINT requires an active transaction".to_string());
                    };
                    let sp_name = name.to_ascii_lowercase();
                    tx.release_savepoint(&sp_name).map_err(|e| e.to_string())?;
                    results.push(CliResult::Message("OK".to_string()));
                }
                ["COMMIT", ..] | ["END", ..] => {
                    let Some(tx) = self.active_tx.take() else {
                        return Err("no active transaction to commit".to_string());
                    };
                    let seq = tx.commit().map_err(|e| e.to_string())?;
                    results.push(CliResult::Message(format!("OK (seq={seq})")));
                }
                ["ROLLBACK", ..] => {
                    let Some(tx) = self.active_tx.take() else {
                        return Err("no active transaction to roll back".to_string());
                    };
                    tx.rollback().map_err(|e| e.to_string())?;
                    results.push(CliResult::Message("OK".to_string()));
                }
                ["SPLIT", ..] => {
                    let parsed = parse_statements(trimmed).map_err(|e| e.to_string())?;
                    if let Some(MorzeStmt::SplitAt(sp)) = parsed.into_iter().next() {
                        let split_key = sp
                            .split_keys
                            .first()
                            .ok_or_else(|| "SPLIT AT requires at least one split key".to_string())?;
                        let shard_id = if let Some(ref target) = sp.target {
                            let split_bytes = self.encode_cluster_routing_key(split_key)?;
                            self.db
                                .explain_route(target, &split_bytes)
                                .map_err(|e| e.to_string())?
                                .shard_id
                        } else {
                            self.pick_active_route()?.shard_id
                        };
                        results.push(self.split_shard(shard_id, split_key)?);
                    } else {
                        return Err("invalid SPLIT statement".to_string());
                    }
                }
                ["COMPACT", ..] => {
                    let parsed = parse_statements(trimmed).map_err(|e| e.to_string())?;
                    if let Some(MorzeStmt::CompactShard(cs)) = parsed.into_iter().next() {
                        results.push(self.compact_shard(cs.shard_id, cs.rewrite_clamped)?);
                    } else {
                        return Err("invalid COMPACT statement".to_string());
                    }
                }
                ["CREATE", ..] | ["DROP", ..] | ["ALTER", ..] | ["TRUNCATE", ..] => {
                    if self.active_tx.is_some() {
                        return Err(
                            "DDL statements are not allowed inside an explicit transaction"
                                .to_string(),
                        );
                    }
                    let ver = self.db.exec_ddl(trimmed).map_err(|e| e.to_string())?;
                    results.push(CliResult::Message(format!("OK (schema_version={ver})")));
                }
                _ if is_query_sql(trimmed) => {
                    if let Some(tx) = self.active_tx.as_mut() {
                        let rows = tx.query(trimmed, Vec::new()).map_err(|e| e.to_string())?;
                        results.push(CliResult::Rows(rows_to_query_table(&rows)));
                    } else {
                        let table = self.query_active_shard(trimmed)?;
                        results.push(CliResult::Rows(table));
                    }
                }
                _ => {
                    if let Some(tx) = self.active_tx.as_mut() {
                        let affected = tx.exec(trimmed, Vec::new()).map_err(|e| e.to_string())?;
                        results.push(CliResult::Message(format!(
                            "OK ({affected} row(s) affected)"
                        )));
                    } else {
                        let affected = self.exec_active_shard(trimmed)?;
                        results.push(CliResult::Message(format!(
                            "OK ({affected} row(s) affected)"
                        )));
                    }
                }
            }
        }
        Ok(results)
    }

    fn list_groups(&self) -> Result<CliResult, String> {
        match self.db.list_table_groups() {
            Ok(rows) => return Ok(CliResult::Rows(rows_to_query_table(&rows))),
            Err(MorzeDbError::SqlError { .. }) => {
                // Fall back to cached shard routes when sys_table_groups is unavailable.
            }
            Err(err) => return Err(err.to_string()),
        }
        let routes = self.db.list_shards(None).map_err(|e| e.to_string())?;
        let mut counts: BTreeMap<u64, usize> = BTreeMap::new();
        for r in routes {
            *counts.entry(r.group_id).or_default() += 1;
        }
        let rows = counts
            .into_iter()
            .map(|(gid, n)| vec![gid.to_string(), n.to_string()])
            .collect();
        Ok(CliResult::Rows(QueryTable::new(
            vec!["group_id".to_string(), "shards".to_string()],
            rows,
        )))
    }

    fn list_tables(&self) -> Result<CliResult, String> {
        let table = self.query_active_shard(
            "SELECT name, type FROM sqlite_master WHERE type = 'table' ORDER BY name",
        )?;
        Ok(CliResult::Rows(table))
    }

    fn show_schema(&self, group: Option<&str>) -> Result<CliResult, String> {
        if let Some(g) = group {
            match self.db.describe_table_group(g) {
                Ok(Some(ddl)) => return Ok(CliResult::Message(ddl)),
                Ok(None) => {}
                Err(MorzeDbError::SqlError { .. }) => {
                    // Fall back to sqlite_master when sys_table_groups is unavailable.
                }
                Err(err) => return Err(err.to_string()),
            }
        }
        let table = self.query_active_shard(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND sql IS NOT NULL ORDER BY name",
        )?;
        if table.rows.is_empty() {
            Ok(CliResult::Message("(no schema defined)".to_string()))
        } else {
            let lines: Vec<String> = table
                .rows
                .into_iter()
                .filter_map(|r| r.into_iter().next())
                .map(|s| format!("{};", s.trim_end_matches(';')))
                .collect();
            Ok(CliResult::Message(lines.join("\n")))
        }
    }

    fn list_shards(&self, group: Option<&str>) -> Result<CliResult, String> {
        let routes = self.db.list_shards(group).map_err(|e| e.to_string())?;
        let mut rows = Vec::with_capacity(routes.len());
        for r in routes {
            let lo = if r.low_key.is_empty() {
                "-inf".to_string()
            } else {
                format!("0x{}", encode_hex(&r.low_key))
            };
            let hi = if r.high_key.is_empty() {
                "+inf".to_string()
            } else {
                format!("0x{}", encode_hex(&r.high_key))
            };
            rows.push(vec![
                r.shard_id.to_string(),
                r.group_id.to_string(),
                lo,
                hi,
                r.owner_addr,
                r.route_epoch.to_string(),
            ]);
        }
        Ok(CliResult::Rows(QueryTable::new(
            vec![
                "shard_id".to_string(),
                "group_id".to_string(),
                "lower_bound".to_string(),
                "upper_bound".to_string(),
                "owner_addr".to_string(),
                "route_epoch".to_string(),
            ],
            rows,
        )))
    }

    fn explain_route(&self, group: &str, key: &str) -> Result<CliResult, String> {
        let key_bytes = self.encode_cluster_routing_key(key)?;
        let route = self
            .db
            .explain_route(group, &key_bytes)
            .map_err(|e| e.to_string())?;
        Ok(CliResult::Rows(QueryTable::new(
            vec![
                "group".to_string(),
                "key".to_string(),
                "shard_id".to_string(),
                "owner_addr".to_string(),
                "route_epoch".to_string(),
                "routing_key_hex".to_string(),
            ],
            vec![vec![
                group.to_string(),
                key.to_string(),
                route.shard_id.to_string(),
                route.owner_addr,
                route.route_epoch.to_string(),
                format!("0x{}", encode_hex(&key_bytes)),
            ]],
        )))
    }

    fn split_shard(&mut self, shard_id: u64, key: &str) -> Result<CliResult, String> {
        let split_bytes = self.encode_cluster_routing_key(key)?;
        let (left_id, right_id, route_epoch) = self
            .db
            .split_shard(shard_id, &split_bytes)
            .map_err(|e| e.to_string())?;
        Ok(CliResult::Message(format!(
            "split shard {shard_id} at 0x{} -> shards {left_id}, {right_id} (route_epoch={route_epoch})",
            encode_hex(&split_bytes)
        )))
    }

    fn compact_shard(&mut self, shard_id: u64, rewrite_clamped: bool) -> Result<CliResult, String> {
        self.compact_shard_with_options(shard_id, None, false, rewrite_clamped)
    }

    fn compact_shard_with_options(
        &mut self,
        shard_id: u64,
        cf_id: Option<u32>,
        major: bool,
        rewrite_clamped: bool,
    ) -> Result<CliResult, String> {
        let res = self
            .db
            .compact_shard_with_options(shard_id, cf_id, major, rewrite_clamped)
            .map_err(|e| e.to_string())?;
        Ok(CliResult::Message(format!(
            "compacted shard {shard_id} (major={major}, rewrite_clamped={rewrite_clamped}, files={}, bytes={})",
            res.files_compacted, res.bytes_rewritten
        )))
    }

    fn use_route(&mut self, group: &str, key: &str) -> Result<CliResult, String> {
        if self.active_tx.is_some() {
            return Err(
                "cannot switch active route with \\use while a transaction is active; COMMIT or ROLLBACK first"
                    .to_string(),
            );
        }
        let key_bytes = self.encode_cluster_routing_key(key)?;
        let route = self
            .db
            .explain_route(group, &key_bytes)
            .map_err(|e| e.to_string())?;
        self.explicit_route = Some((group.to_string(), key_bytes));
        Ok(CliResult::Message(format!(
            "active route: group={group} shard_id={} owner={}",
            route.shard_id, route.owner_addr
        )))
    }

    fn use_shard(&mut self, shard_id: u64) -> Result<CliResult, String> {
        if self.active_tx.is_some() {
            return Err(
                "cannot switch active shard with \\shard while a transaction is active; COMMIT or ROLLBACK first"
                    .to_string(),
            );
        }
        let routes = self.db.list_shards(None).map_err(|e| e.to_string())?;
        let route = routes
            .into_iter()
            .find(|r| r.shard_id == shard_id)
            .ok_or_else(|| format!("unknown shard_id {shard_id}"))?;
        let group_str = route.group_id.to_string();
        self.explicit_route = Some((group_str, route.low_key));
        Ok(CliResult::Message(format!(
            "active shard: shard_id={} group_id={} owner={}",
            route.shard_id, route.group_id, route.owner_addr
        )))
    }

    fn scan_range(
        &self,
        group: &str,
        lo: &str,
        hi: &str,
        limit: u32,
    ) -> Result<CliResult, String> {
        self.scan_range_cf(group, 0, lo, hi, limit)
    }

    fn scan_range_cf(
        &self,
        group: &str,
        cf_id: u32,
        lo: &str,
        hi: &str,
        limit: u32,
    ) -> Result<CliResult, String> {
        let lo_bytes = if lo == "-" || lo == "-inf" {
            Vec::new()
        } else {
            self.encode_cluster_routing_key(lo)?
        };
        let hi_bytes = if hi == "+" || hi == "+inf" {
            Vec::new()
        } else {
            self.encode_cluster_routing_key(hi)?
        };
        let mut rows = Vec::new();
        for item in self
            .db
            .scan_range(group, cf_id, &lo_bytes, &hi_bytes, limit.max(1))
            .take(limit as usize)
        {
            let pair = item.map_err(|e| e.to_string())?;
            rows.push(vec![
                format!("0x{}", encode_hex(&pair.key)),
                format!("0x{}", encode_hex(&pair.val)),
            ]);
        }
        Ok(CliResult::Rows(QueryTable::new(
            vec!["key_hex".to_string(), "val_hex".to_string()],
            rows,
        )))
    }

    fn skip_scan(
        &self,
        group: &str,
        prefix_len: u32,
        start: &str,
        limit: u32,
    ) -> Result<CliResult, String> {
        self.skip_scan_cf(group, 0, prefix_len, start, limit)
    }

    fn skip_scan_cf(
        &self,
        group: &str,
        cf_id: u32,
        prefix_len: u32,
        start: &str,
        limit: u32,
    ) -> Result<CliResult, String> {
        let start_bytes = if start == "-" || start == "-inf" {
            Vec::new()
        } else {
            self.encode_cluster_routing_key(start)?
        };
        let mut rows = Vec::new();
        for item in self
            .db
            .skip_scan_prefixes(group, cf_id, prefix_len, &start_bytes, limit)
        {
            let prefix = item.map_err(|e| e.to_string())?;
            rows.push(vec![format!("0x{}", encode_hex(&prefix))]);
        }
        Ok(CliResult::Rows(QueryTable::new(
            vec!["prefix_hex".to_string()],
            rows,
        )))
    }

    fn health(&self) -> Result<CliResult, String> {
        let mut rows = Vec::with_capacity(self.anchor_addrs.len());
        for addr in &self.anchor_addrs {
            match self.db.cluster_health(addr) {
                Ok(h) => rows.push(vec![
                    addr.clone(),
                    h.node_id.to_string(),
                    h.shard_count.to_string(),
                    h.uptime_ms.to_string(),
                    h.status,
                ]),
                Err(e) => rows.push(vec![
                    addr.clone(),
                    "-".to_string(),
                    "-".to_string(),
                    "-".to_string(),
                    format!("error: {e}"),
                ]),
            }
        }
        Ok(CliResult::Rows(QueryTable::new(
            vec![
                "addr".to_string(),
                "node_id".to_string(),
                "shard_count".to_string(),
                "uptime_ms".to_string(),
                "status".to_string(),
            ],
            rows,
        )))
    }

    fn stats(&self) -> Result<CliResult, String> {
        let route_epoch = self.db.router().latest_route_epoch();
        let cached_shards = self.db.router().list_shards(None).len();
        let table_groups = self.db.router().table_groups().len();
        let mut rows = Vec::with_capacity(self.anchor_addrs.len());
        for addr in &self.anchor_addrs {
            match self.db.cluster_health(addr) {
                Ok(h) => {
                    let overloaded = h.status.to_ascii_lowercase().contains("overload");
                    rows.push(vec![
                        addr.clone(),
                        h.node_id.to_string(),
                        h.shard_count.to_string(),
                        h.uptime_ms.to_string(),
                        route_epoch.to_string(),
                        cached_shards.to_string(),
                        table_groups.to_string(),
                        if overloaded { "true" } else { "false" }.to_string(),
                        h.status,
                    ]);
                }
                Err(e) => {
                    rows.push(vec![
                        addr.clone(),
                        "-".to_string(),
                        "-".to_string(),
                        "-".to_string(),
                        route_epoch.to_string(),
                        cached_shards.to_string(),
                        table_groups.to_string(),
                        "-".to_string(),
                        format!("error: {e}"),
                    ]);
                }
            }
        }
        Ok(CliResult::Rows(QueryTable::new(
            vec![
                "addr".to_string(),
                "node_id".to_string(),
                "open_shards".to_string(),
                "uptime_ms".to_string(),
                "route_epoch".to_string(),
                "cached_shards".to_string(),
                "table_groups".to_string(),
                "overloaded".to_string(),
                "status".to_string(),
            ],
            rows,
        )))
    }

    fn outbox(&self, shard_id: Option<u64>) -> Result<CliResult, String> {
        let routes = self.db.list_shards(None).map_err(|e| e.to_string())?;
        let filtered: Vec<ShardRouteInfo> = match shard_id {
            Some(target) => routes
                .into_iter()
                .filter(|r| r.shard_id == target)
                .collect(),
            None => routes,
        };
        if let Some(target) = shard_id {
            if filtered.is_empty() {
                return Err(format!("unknown shard_id {target}"));
            }
        }
        let mut rows = Vec::with_capacity(filtered.len());
        for r in filtered {
            match self.db.query_outbox(r.shard_id, 64) {
                Ok(res) => {
                    rows.push(vec![
                        r.shard_id.to_string(),
                        r.group_id.to_string(),
                        r.owner_addr,
                        res.pending_count.to_string(),
                        res.max_outbox_seq.to_string(),
                        format_outbox_watermarks(&res.watermarks),
                        "ok".to_string(),
                    ]);
                }
                Err(e) => {
                    rows.push(vec![
                        r.shard_id.to_string(),
                        r.group_id.to_string(),
                        r.owner_addr,
                        "-".to_string(),
                        "-".to_string(),
                        "-".to_string(),
                        format!("error: {e}"),
                    ]);
                }
            }
        }
        Ok(CliResult::Rows(QueryTable::new(
            vec![
                "shard_id".to_string(),
                "group_id".to_string(),
                "owner_addr".to_string(),
                "pending".to_string(),
                "max_outbox_seq".to_string(),
                "watermarks".to_string(),
                "status".to_string(),
            ],
            rows,
        )))
    }

    fn fsck(&self) -> Result<CliResult, String> {
        let mut rows = Vec::new();
        for addr in &self.anchor_addrs {
            match self.db.cluster_health(addr) {
                Ok(h) if h.status.eq_ignore_ascii_case("ok") => rows.push(vec![
                    "health".to_string(),
                    addr.clone(),
                    "ok".to_string(),
                    format!("node_id={} shards={}", h.node_id, h.shard_count),
                ]),
                Ok(h) => rows.push(vec![
                    "health".to_string(),
                    addr.clone(),
                    "error".to_string(),
                    format!("status={}", h.status),
                ]),
                Err(e) => rows.push(vec![
                    "health".to_string(),
                    addr.clone(),
                    "error".to_string(),
                    e.to_string(),
                ]),
            }
        }

        let routes = self.db.list_shards(None).map_err(|e| e.to_string())?;
        let mut by_group: BTreeMap<u64, Vec<&ShardRouteInfo>> = BTreeMap::new();
        for r in &routes {
            if r.shard_id == 0 {
                continue;
            }
            by_group.entry(r.group_id).or_default().push(r);
        }
        let has_user_groups = !by_group.is_empty();
        for (group_id, mut shards) in by_group {
            shards.sort_by(|a, b| a.low_key.cmp(&b.low_key));
            let (status, detail) = check_cluster_shard_bounds(&shards);
            rows.push(vec![
                "shard_bounds".to_string(),
                format!("group:{group_id}"),
                status,
                detail,
            ]);
        }
        if !has_user_groups {
            rows.push(vec![
                "shard_bounds".to_string(),
                "-".to_string(),
                "error".to_string(),
                "no shards registered in Shard 0".to_string(),
            ]);
        }

        Ok(CliResult::Rows(QueryTable::new(
            vec![
                "check".to_string(),
                "scope".to_string(),
                "status".to_string(),
                "detail".to_string(),
            ],
            rows,
        )))
    }
}

fn format_outbox_watermarks(watermarks: &[morzedb_client::OutboxWatermark]) -> String {
    if watermarks.is_empty() {
        return "-".to_string();
    }
    watermarks
        .iter()
        .map(|w| format!("{}->{}", w.source_shard_id, w.applied_seq))
        .collect::<Vec<_>>()
        .join(", ")
}

fn check_cluster_shard_bounds(shards: &[&ShardRouteInfo]) -> (String, String) {
    if shards.is_empty() {
        return ("ok".to_string(), "empty".to_string());
    }
    if !shards[0].low_key.is_empty() {
        return (
            "error".to_string(),
            format!("first shard {} does not start at -inf", shards[0].shard_id),
        );
    }
    for pair in shards.windows(2) {
        let prev = pair[0];
        let cur = pair[1];
        if prev.high_key.is_empty() || prev.high_key != cur.low_key {
            return (
                "error".to_string(),
                format!(
                    "gap or overlap between shard {} and shard {}",
                    prev.shard_id, cur.shard_id
                ),
            );
        }
    }
    let last = shards[shards.len() - 1];
    if !last.high_key.is_empty() {
        return (
            "error".to_string(),
            format!("last shard {} does not end at +inf", last.shard_id),
        );
    }
    for s in shards {
        if s.owner_addr.trim().is_empty() {
            return (
                "error".to_string(),
                format!("shard {} has empty owner_addr", s.shard_id),
            );
        }
    }
    (
        "ok".to_string(),
        format!("{} contiguous shard(s)", shards.len()),
    )
}

fn rows_to_query_table(rows: &[Row]) -> QueryTable {
    let Some(first) = rows.first() else {
        return QueryTable::default();
    };
    let columns = first.columns().to_vec();
    let str_rows = rows
        .iter()
        .map(|r| r.values().iter().map(sql_value_to_string).collect())
        .collect();
    let typed_rows = rows.iter().map(|r| r.values().to_vec()).collect();
    QueryTable::with_typed_rows(columns, str_rows, typed_rows)
}

fn sql_value_to_string(val: &SqlValue) -> String {
    match val {
        SqlValue::Null => "NULL".to_string(),
        SqlValue::Int(i) => i.to_string(),
        SqlValue::Real(f) => f.to_string(),
        SqlValue::Text(s) => s.clone(),
        SqlValue::Blob(b) => format!("0x{}", encode_hex(b)),
    }
}

fn load_shard_state(dir: &Path) -> Result<ShardState, String> {
    let path = dir.join("shards.json");
    if !path.exists() {
        return Ok(ShardState::new());
    }
    let bytes = fs::read(&path)
        .map_err(|e| format!("failed to read shard state '{}': {e}", path.display()))?;
    serde_json::from_slice(&bytes)
        .map_err(|e| format!("failed to parse shard state '{}': {e}", path.display()))
}

fn atomic_write(path: &Path, bytes: &[u8]) -> Result<(), String> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("meta");
    let tmp = path.with_file_name(format!("{file_name}.tmp.{}.{seq}", std::process::id()));
    {
        let mut f = File::create(&tmp)
            .map_err(|e| format!("failed to create '{}': {e}", tmp.display()))?;
        f.write_all(bytes)
            .map_err(|e| format!("failed to write '{}': {e}", tmp.display()))?;
        f.sync_all()
            .map_err(|e| format!("failed to sync '{}': {e}", tmp.display()))?;
    }
    fs::rename(&tmp, path)
        .map_err(|e| format!("failed to rename '{}' to '{}': {e}", tmp.display(), path.display()))?;
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        let dir = File::open(parent)
            .map_err(|e| format!("failed to open directory '{}' for sync: {e}", parent.display()))?;
        dir.sync_all()
            .map_err(|e| format!("failed to sync directory '{}': {e}", parent.display()))?;
    }
    Ok(())
}

/// Strip leading whitespace, `-- ...` line comments, and `/* ... */` block comments.
pub(crate) fn strip_leading_comments(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        if let Some(rest) = s.strip_prefix("--") {
            match rest.find('\n') {
                Some(idx) => s = &rest[idx + 1..],
                None => return "",
            }
        } else if let Some(rest) = s.strip_prefix("/*") {
            match rest.find("*/") {
                Some(idx) => s = &rest[idx + 2..],
                None => return "",
            }
        } else {
            return s;
        }
    }
}

fn encode_cluster_routing_key_value(key: &str) -> Result<Vec<u8>, String> {
    let raw = key.trim();
    let was_quoted = (raw.starts_with('\'') && raw.ends_with('\'') && raw.len() >= 2)
        || (raw.starts_with('"') && raw.ends_with('"') && raw.len() >= 2);
    let unquoted = if was_quoted {
        &raw[1..raw.len() - 1]
    } else {
        raw
    };
    if !was_quoted {
        if let Some(hex) = unquoted
            .strip_prefix("0x")
            .or_else(|| unquoted.strip_prefix("0X"))
        {
            return decode_hex(hex);
        }
        if let Ok(int_val) = unquoted.parse::<i64>() {
            return morzedb_client::encode_partition_key(&[SqlValue::Int(int_val)])
                .map_err(|e| e.to_string());
        }
    }
    morzedb_client::encode_partition_key(&[SqlValue::Text(unquoted.to_string())])
        .map_err(|e| e.to_string())
}

fn strip_sql_literals_and_comments(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut chars = sql.chars().peekable();
    let mut in_single = false;
    let mut in_double = false;
    let mut in_line_comment = false;
    let mut in_block_comment = false;

    while let Some(ch) = chars.next() {
        if in_line_comment {
            if ch == '\n' {
                in_line_comment = false;
                out.push('\n');
            }
            continue;
        }
        if in_block_comment {
            if ch == '*' && chars.peek() == Some(&'/') {
                let _ = chars.next();
                in_block_comment = false;
                out.push(' ');
            }
            continue;
        }
        if in_single {
            if ch == '\'' {
                if chars.peek() == Some(&'\'') {
                    let _ = chars.next();
                } else {
                    in_single = false;
                    out.push(' ');
                }
            }
            continue;
        }
        if in_double {
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    let _ = chars.next();
                } else {
                    in_double = false;
                    out.push(' ');
                }
            }
            continue;
        }
        match ch {
            '\'' => in_single = true,
            '"' => in_double = true,
            '-' if chars.peek() == Some(&'-') => {
                let _ = chars.next();
                in_line_comment = true;
                out.push(' ');
            }
            '/' if chars.peek() == Some(&'*') => {
                let _ = chars.next();
                in_block_comment = true;
                out.push(' ');
            }
            _ => out.push(ch),
        }
    }
    out
}

fn is_dml_returning_sql(sql: &str) -> bool {
    let stripped = strip_leading_comments(sql);
    let first_kw = stripped.split_whitespace().next().unwrap_or("");
    if first_kw.eq_ignore_ascii_case("SELECT")
        || first_kw.eq_ignore_ascii_case("PRAGMA")
        || first_kw.eq_ignore_ascii_case("EXPLAIN")
    {
        return false;
    }
    let cleaned = strip_sql_literals_and_comments(stripped);
    let has_returning = cleaned
        .split_whitespace()
        .any(|tok| tok.trim_end_matches(';').eq_ignore_ascii_case("RETURNING"));
    if !has_returning {
        return false;
    }
    if first_kw.eq_ignore_ascii_case("WITH") {
        return cleaned.split_whitespace().any(|tok| {
            let t = tok.trim_end_matches(';');
            t.eq_ignore_ascii_case("INSERT")
                || t.eq_ignore_ascii_case("UPDATE")
                || t.eq_ignore_ascii_case("DELETE")
        });
    }
    true
}

fn is_query_sql(sql: &str) -> bool {
    let stripped = strip_leading_comments(sql);
    let first_kw = stripped.split_whitespace().next().unwrap_or("");
    if first_kw.eq_ignore_ascii_case("SELECT")
        || first_kw.eq_ignore_ascii_case("WITH")
        || first_kw.eq_ignore_ascii_case("PRAGMA")
        || first_kw.eq_ignore_ascii_case("EXPLAIN")
    {
        return true;
    }
    is_dml_returning_sql(stripped)
}

fn first_keywords(sql: &str) -> Vec<String> {
    strip_leading_comments(sql)
        .split_whitespace()
        .take(4)
        .map(|w| w.trim_end_matches(';').to_ascii_uppercase())
        .collect()
}

fn encode_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn decode_hex(s: &str) -> Result<Vec<u8>, String> {
    if s.is_empty() {
        return Ok(Vec::new());
    }
    if !s.len().is_multiple_of(2) {
        return Err(format!("invalid hex string length: '{s}'"));
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    for i in (0..s.len()).step_by(2) {
        let byte = u8::from_str_radix(&s[i..i + 2], 16)
            .map_err(|e| format!("invalid hex byte '{}': {e}", &s[i..i + 2]))?;
        out.push(byte);
    }
    Ok(out)
}

/// Split SQL text on top-level semicolons, respecting quotes, line/block comments,
/// and `CREATE [TEMP|TEMPORARY] TRIGGER ... BEGIN ... END;` bodies.
/// Comment-only segments are omitted so results stay aligned with `parse_statements`.
pub(crate) fn split_sql_statements(input: &str) -> Vec<String> {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum TriggerHeaderState {
        Start,
        SawCreate,
        InTriggerHeader,
        NotTrigger,
    }

    let mut out = Vec::new();
    let mut current = String::new();
    let mut chars = input.chars().peekable();
    let mut in_single = false;
    let mut in_double = false;
    let mut in_line_comment = false;
    let mut in_block_comment = false;
    let mut header_state = TriggerHeaderState::Start;
    let mut in_trigger_body = false;
    let mut case_depth = 0usize;
    let mut nested_begin_depth = 0usize;
    let mut word = String::new();

    let flush_word = |word: &mut String,
                      header_state: &mut TriggerHeaderState,
                      in_trigger_body: &mut bool,
                      case_depth: &mut usize,
                      nested_begin_depth: &mut usize| {
        if word.is_empty() {
            return;
        }
        if *in_trigger_body {
            if word.eq_ignore_ascii_case("CASE") {
                *case_depth += 1;
            } else if word.eq_ignore_ascii_case("BEGIN") {
                *nested_begin_depth += 1;
            } else if word.eq_ignore_ascii_case("END") {
                if *case_depth > 0 {
                    *case_depth -= 1;
                } else if *nested_begin_depth > 0 {
                    *nested_begin_depth -= 1;
                } else {
                    *in_trigger_body = false;
                }
            }
        } else {
            match *header_state {
                TriggerHeaderState::Start => {
                    if word.eq_ignore_ascii_case("CREATE") {
                        *header_state = TriggerHeaderState::SawCreate;
                    } else {
                        *header_state = TriggerHeaderState::NotTrigger;
                    }
                }
                TriggerHeaderState::SawCreate => {
                    if word.eq_ignore_ascii_case("TEMP")
                        || word.eq_ignore_ascii_case("TEMPORARY")
                    {
                        // stay in SawCreate
                    } else if word.eq_ignore_ascii_case("TRIGGER") {
                        *header_state = TriggerHeaderState::InTriggerHeader;
                    } else {
                        *header_state = TriggerHeaderState::NotTrigger;
                    }
                }
                TriggerHeaderState::InTriggerHeader => {
                    if word.eq_ignore_ascii_case("BEGIN") {
                        *in_trigger_body = true;
                        *case_depth = 0;
                        *nested_begin_depth = 0;
                    }
                }
                TriggerHeaderState::NotTrigger => {}
            }
        }
        word.clear();
    };

    while let Some(ch) = chars.next() {
        if in_line_comment {
            current.push(ch);
            if ch == '\n' {
                in_line_comment = false;
            }
            continue;
        }
        if in_block_comment {
            current.push(ch);
            if ch == '*' && chars.peek() == Some(&'/') {
                current.push(chars.next().expect("peeked"));
                in_block_comment = false;
            }
            continue;
        }
        if in_single {
            current.push(ch);
            if ch == '\'' {
                if chars.peek() == Some(&'\'') {
                    current.push(chars.next().expect("peeked"));
                } else {
                    in_single = false;
                }
            }
            continue;
        }
        if in_double {
            current.push(ch);
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    current.push(chars.next().expect("peeked"));
                } else {
                    in_double = false;
                }
            }
            continue;
        }
        if ch.is_ascii_alphanumeric() || ch == '_' {
            word.push(ch);
            current.push(ch);
            continue;
        }
        flush_word(
            &mut word,
            &mut header_state,
            &mut in_trigger_body,
            &mut case_depth,
            &mut nested_begin_depth,
        );
        match ch {
            '-' if chars.peek() == Some(&'-') => {
                current.push(ch);
                current.push(chars.next().expect("peeked"));
                in_line_comment = true;
            }
            '/' if chars.peek() == Some(&'*') => {
                current.push(ch);
                current.push(chars.next().expect("peeked"));
                in_block_comment = true;
            }
            '\'' => {
                in_single = true;
                current.push(ch);
            }
            '"' => {
                in_double = true;
                current.push(ch);
            }
            ';' if !in_trigger_body => {
                let trimmed = current.trim();
                if !strip_leading_comments(trimmed).is_empty() {
                    out.push(trimmed.to_string());
                }
                current.clear();
                header_state = TriggerHeaderState::Start;
                case_depth = 0;
                nested_begin_depth = 0;
            }
            _ => current.push(ch),
        }
    }
    flush_word(
        &mut word,
        &mut header_state,
        &mut in_trigger_body,
        &mut case_depth,
        &mut nested_begin_depth,
    );
    let trimmed = current.trim();
    if !strip_leading_comments(trimmed).is_empty() {
        out.push(trimmed.to_string());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formatters_escape_csv_and_emit_valid_json_and_table() {
        let table = QueryTable::new(
            vec!["id".to_string(), "note".to_string()],
            vec![
                vec!["1".to_string(), "hello, \"world\"".to_string()],
                vec!["2".to_string(), "line1\nline2".to_string()],
            ],
        );

        let csv = format_csv(&table);
        assert_eq!(
            csv,
            "id,note\n1,\"hello, \"\"world\"\"\"\n2,\"line1\nline2\""
        );

        let json = format_json(&table);
        let parsed: serde_json::Value = serde_json::from_str(&json).expect("valid json");
        assert_eq!(parsed.as_array().unwrap().len(), 2);
        assert_eq!(parsed[0]["note"], "hello, \"world\"");

        let tbl = format_table(&table);
        assert!(tbl.contains("+----+"));
        assert!(tbl.contains("| id |"));
        assert!(tbl.contains("(2 rows)"));
    }

    #[test]
    fn shard_state_tracks_splits_and_lookup() {
        let mut state = ShardState::new();
        state.ensure_group("kv_range");
        assert_eq!(state.shards.len(), 1);
        assert_eq!(state.shards[0].shard_id, 1);
    }

    #[test]
    fn format_table_sanitizes_newlines_and_uses_char_width() {
        let table = QueryTable::new(
            vec!["id".to_string(), "note".to_string()],
            vec![
                vec!["1".to_string(), "a\nb\r\nc".to_string()],
                vec!["2".to_string(), "cafe\u{00e9}".to_string()],
            ],
        );
        let rendered = format_table(&table);
        let lines: Vec<&str> = rendered.lines().collect();
        // header border, header, separator, 2 data rows, bottom border, footer
        assert_eq!(lines.len(), 7, "embedded newlines must not break rows:\n{rendered}");
        let expected_len = lines[0].chars().count();
        for line in &lines[..6] {
            assert_eq!(
                line.chars().count(),
                expected_len,
                "misaligned line in:\n{rendered}"
            );
        }
    }

    #[test]
    fn split_sql_statements_handles_block_comments_and_skips_comment_only() {
        let sql = "/* header; comment; */; /* c1 */ SELECT 1; -- trailing\n;";
        let stmts = split_sql_statements(sql);
        assert_eq!(stmts, vec!["/* c1 */ SELECT 1"]);
        assert_eq!(strip_leading_comments("/* a */ -- b\nBEGIN"), "BEGIN");
        assert_eq!(first_keywords("/* comment */ -- line\nBEGIN;"), vec!["BEGIN"]);
    }

    #[test]
    fn split_sql_statements_preserves_trigger_begin_end_and_case() {
        let sql = concat!(
            "BEGIN; SELECT 1; COMMIT; ",
            "CREATE TRIGGER tr AFTER INSERT ON t BEGIN ",
            "UPDATE s SET v = CASE WHEN NEW.x > 0 THEN 1 ELSE 0 END; ",
            "INSERT INTO log VALUES ('END;'); ",
            "/* END; */ ",
            "END; ",
            "CREATE TEMP TRIGGER tr2 BEFORE DELETE ON t BEGIN DELETE FROM log WHERE id = OLD.id; END; ",
            "SELECT 2;"
        );
        let stmts = split_sql_statements(sql);
        assert_eq!(stmts.len(), 6, "{stmts:?}");
        assert_eq!(stmts[0], "BEGIN");
        assert_eq!(stmts[1], "SELECT 1");
        assert_eq!(stmts[2], "COMMIT");
        assert!(stmts[3].starts_with("CREATE TRIGGER tr "));
        assert!(stmts[3].ends_with("END"));
        assert!(stmts[4].starts_with("CREATE TEMP TRIGGER tr2 "));
        assert!(stmts[4].ends_with("END"));
        assert_eq!(stmts[5], "SELECT 2");
    }

    #[test]
    fn format_outbox_watermarks_renders_source_to_seq_rows() {
        assert_eq!(format_outbox_watermarks(&[]), "-");
        let wms = vec![
            morzedb_client::OutboxWatermark {
                source_shard_id: 2,
                applied_seq: 41,
            },
            morzedb_client::OutboxWatermark {
                source_shard_id: 5,
                applied_seq: 99,
            },
        ];
        assert_eq!(format_outbox_watermarks(&wms), "2->41, 5->99");
    }

    #[test]
    fn encode_cluster_routing_key_handles_int_quoted_text_and_hex() {
        let int_enc = encode_cluster_routing_key_value("123").unwrap();
        let expected_int =
            morzedb_client::encode_partition_key(&[SqlValue::Int(123)]).unwrap();
        assert_eq!(int_enc, expected_int);

        let quoted_num = encode_cluster_routing_key_value("'123'").unwrap();
        let expected_text =
            morzedb_client::encode_partition_key(&[SqlValue::Text("123".to_string())]).unwrap();
        assert_eq!(quoted_num, expected_text);
        assert_ne!(quoted_num, int_enc);

        let bare_text = encode_cluster_routing_key_value("alice").unwrap();
        let expected_alice =
            morzedb_client::encode_partition_key(&[SqlValue::Text("alice".to_string())]).unwrap();
        assert_eq!(bare_text, expected_alice);

        let hex_enc = encode_cluster_routing_key_value("0xdeadbeef").unwrap();
        assert_eq!(hex_enc, vec![0xde, 0xad, 0xbe, 0xef]);

        let quoted_hex = encode_cluster_routing_key_value("'0xdeadbeef'").unwrap();
        let expected_quoted_hex =
            morzedb_client::encode_partition_key(&[SqlValue::Text("0xdeadbeef".to_string())])
                .unwrap();
        assert_eq!(quoted_hex, expected_quoted_hex);
        assert_ne!(quoted_hex, hex_enc);
    }

    #[test]
    fn is_query_sql_recognizes_returning_clause() {
        assert!(is_query_sql("SELECT 1"));
        assert!(is_query_sql(
            "INSERT INTO t(id) VALUES (1) RETURNING id;"
        ));
        assert!(is_query_sql(
            "DELETE FROM t WHERE id = 1 returning *;"
        ));
        assert!(!is_query_sql("INSERT INTO t(id) VALUES (1);"));
        assert!(!is_query_sql(
            "INSERT INTO t VALUES (1, 'we are returning soon');"
        ));
        assert!(!is_query_sql(
            "INSERT INTO t VALUES (1, 'it''s returning');"
        ));
        assert!(!is_query_sql(
            "INSERT INTO t VALUES (1) -- returning\n;"
        ));
        assert!(!is_query_sql(
            "INSERT INTO t VALUES (1) /* returning */;"
        ));
        assert!(!is_query_sql(
            "INSERT INTO t (\"returning\") VALUES (1);"
        ));
        assert!(!is_dml_returning_sql("SELECT * FROM t"));
        assert!(is_dml_returning_sql(
            "INSERT INTO t(id) VALUES (1) RETURNING id;"
        ));
    }

    #[test]
    fn local_backend_persists_dml_returning_in_wal() {
        let dir = std::env::temp_dir().join(format!(
            "morzedb-cli-returning-wal-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        {
            let mut backend = LocalBackend::open(&dir).expect("open local");
            backend
                .execute_sql("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT);")
                .expect("create table");
            let res = backend
                .execute_sql("INSERT INTO items (id, name) VALUES (1, 'alpha') RETURNING id, name;")
                .expect("insert returning");
            assert!(matches!(&res[0], CliResult::Rows(t) if t.rows.len() == 1));
        }
        {
            let mut backend = LocalBackend::open(&dir).expect("reopen local");
            let res = backend
                .execute_sql("SELECT id, name FROM items WHERE id = 1;")
                .expect("select after reopen");
            match &res[0] {
                CliResult::Rows(t) => {
                    assert_eq!(t.rows, vec![vec!["1".to_string(), "alpha".to_string()]]);
                }
                other => panic!("expected rows, got {other:?}"),
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
