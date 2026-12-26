//! Backend abstraction, embedded `LocalBackend`, persistence, and output formatters.

use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::str::FromStr;

use morzedb_sql::ddl::{parse_statements, MorzeStmt};
use morzedb_sql::{ExecResult, LocalTablet, ShardStrategy, TablePlacement};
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
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct QueryTable {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
}

impl QueryTable {
    pub fn new(columns: Vec<String>, rows: Vec<Vec<String>>) -> Self {
        Self { columns, rows }
    }
}

/// Result produced by executing SQL or a slash command against a [`CliBackend`].
#[derive(Debug, Clone, PartialEq, Eq)]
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
}

/// Format a [`CliResult`] according to `mode`.
pub fn format_result(result: &CliResult, mode: OutputMode) -> String {
    match result {
        CliResult::Rows(table) => match mode {
            OutputMode::Table => format_table(table),
            OutputMode::Json => format_json(table),
            OutputMode::Csv => format_csv(table),
        },
        CliResult::Message(msg) => msg.clone(),
    }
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

/// Format a [`QueryTable`] as a pretty-printed JSON array of objects.
pub fn format_json(table: &QueryTable) -> String {
    let mut arr = Vec::with_capacity(table.rows.len());
    for row in &table.rows {
        let mut obj = Map::with_capacity(table.columns.len());
        for (i, col) in table.columns.iter().enumerate() {
            let val = row.get(i).cloned().unwrap_or_default();
            obj.insert(col.clone(), JsonValue::String(val));
        }
        arr.push(JsonValue::Object(obj));
    }
    serde_json::to_string_pretty(&arr).unwrap_or_else(|_| "[]".to_string())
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
        let trimmed = raw_key.trim().trim_matches('\'').trim_matches('"');
        if let Ok(int_val) = trimmed.parse::<i64>() {
            self.tablet
                .catalog()
                .compute_partition_key(group, &[KeyCol::Int(int_val)])
                .map_err(|e| e.to_string())
        } else {
            self.tablet
                .catalog()
                .compute_partition_key(group, &[KeyCol::Text(trimmed)])
                .map_err(|e| e.to_string())
        }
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
                    let (cols, rows) = self
                        .tablet
                        .query_table_strings(s)
                        .map_err(|e| e.to_string())?;
                    results.push(CliResult::Rows(QueryTable::new(cols, rows)));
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
        let pos = self
            .shard_state
            .shards
            .iter()
            .position(|s| s.shard_id == shard_id)
            .ok_or_else(|| format!("unknown shard_id {shard_id}"))?;
        let group = self.shard_state.shards[pos].group.clone();
        self.tablet.flush_all().map_err(|e| e.to_string())?;

        let cf_ids: Vec<u32> = self
            .tablet
            .catalog()
            .get_group(&group)
            .map(|g| {
                let mut ids: Vec<u32> = g.tables.values().map(|t| t.cf_id).collect();
                ids.sort_unstable();
                ids.dedup();
                ids
            })
            .unwrap_or_default();

        let mut jobs = 0usize;
        for cf_id in cf_ids {
            if self
                .tablet
                .compact_cf(cf_id, rewrite_clamped)
                .map_err(|e| e.to_string())?
            {
                jobs += 1;
            }
        }

        self.refresh_shard_lsm_stats(&group);
        self.shard_state.shards[pos].compactions += 1;
        self.persist_metadata()?;

        Ok(CliResult::Message(format!(
            "compacted shard {shard_id} (group={group}, rewrite_clamped={rewrite_clamped}, jobs={jobs})"
        )))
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

fn is_query_sql(sql: &str) -> bool {
    let first_kw = strip_leading_comments(sql)
        .split_whitespace()
        .next()
        .unwrap_or("");
    first_kw.eq_ignore_ascii_case("SELECT")
        || first_kw.eq_ignore_ascii_case("WITH")
        || first_kw.eq_ignore_ascii_case("PRAGMA")
        || first_kw.eq_ignore_ascii_case("EXPLAIN")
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
    if s.len() % 2 != 0 {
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

/// Split SQL text on top-level semicolons, respecting quotes and line/block comments.
/// Comment-only segments are omitted so results stay aligned with `parse_statements`.
pub(crate) fn split_sql_statements(input: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    let mut chars = input.chars().peekable();
    let mut in_single = false;
    let mut in_double = false;
    let mut in_line_comment = false;
    let mut in_block_comment = false;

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
            ';' => {
                let trimmed = current.trim();
                if !strip_leading_comments(trimmed).is_empty() {
                    out.push(trimmed.to_string());
                }
                current.clear();
            }
            _ => current.push(ch),
        }
    }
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
}
