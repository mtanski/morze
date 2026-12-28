//! Embedded single-node local SQL backend backed by `turso_core` + `morze-lsm`
//! + CRC32-framed `MDBC` v2 WAL segments + atomic `ShardManifestFile` snapshots.
//!
//! Crash-safety contract:
//! - Tolerates a truncated or corrupt final frame ONLY at the very end of the
//!   highest WAL segment on open (recording `truncated_tail_ignored = true`).
//! - Fails closed on mid-log corruption or corruption in any earlier segment.
//! - [`LocalDb::checkpoint`] flushes all dirty memtables to immutable SSTs,
//!   atomically replaces `manifest.mdmf`, and deletes obsolete WAL segments so
//!   replay never grows unboundedly.

use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use morze_lsm::{LsmConfig, LsmManifest};
use morzedb_dbnode::{ShardManifestFile, SstFileId};
use morzedb_proto::SqlValue;
use morzedb_turso_lsm::{
    decode_batch_ref, materialize_cleared_prefixes_into_lsm, LaneDbHandle, SstChunkStore, WalSink,
    MAX_BATCH_BYTES,
};
use serde::{Deserialize, Serialize};
use turso_core::{Numeric, Value};
use turso_parser::lexer::Lexer;
use turso_parser::token::TokenType;

use crate::classify::{classify_sql, split_sql_statements, SqlRoute, StatementBuffer};
use crate::format::{format_exec_result, format_query_result, OutputFormat};
use crate::CliError;

const MANIFEST_FILE_NAME: &str = "manifest.mdmf";
const SCHEMA_LOG_NAME: &str = "schema.json";
const WAL_RECORD_HEADER_LEN: usize = 4;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SchemaLog {
    manifest_gen: u64,
    stmts: Vec<String>,
}

/// Output of executing a single SQL statement against [`LocalDb`].
#[derive(Debug, Clone)]
pub enum LocalExecOutput {
    Rows {
        columns: Vec<String>,
        rows: Vec<Vec<SqlValue>>,
    },
    Exec {
        rows_affected: u64,
        last_insert_rowid: i64,
    },
}

/// Summary returned by [`LocalDb::checkpoint`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalCheckpointReport {
    pub manifest_gen: u64,
    pub flushed_wal_seg: u64,
    pub flushed_tx_seq: u64,
    pub ssts_written: usize,
    pub wal_segments_removed: usize,
}

struct FileChunkStore {
    sst_dir: PathBuf,
}

impl FileChunkStore {
    fn sst_path(&self, chunk_id: u128) -> PathBuf {
        self.sst_dir.join(format!("{chunk_id:032x}.sst"))
    }
}

impl SstChunkStore for FileChunkStore {
    fn get_range(&self, chunk_id: u128, offset: u64, len: u32) -> Result<Vec<u8>, String> {
        use std::io::{Read, Seek, SeekFrom};
        let path = self.sst_path(chunk_id);
        let mut f = File::open(&path)
            .map_err(|e| format!("failed to open SST '{}': {e}", path.display()))?;
        f.seek(SeekFrom::Start(offset))
            .map_err(|e| format!("failed to seek SST '{}': {e}", path.display()))?;
        let mut buf = vec![0u8; len as usize];
        f.read_exact(&mut buf)
            .map_err(|e| format!("failed to read SST '{}': {e}", path.display()))?;
        Ok(buf)
    }

    fn put_chunk(&self, chunk_id: u128, data: Vec<u8>) -> Result<(), String> {
        let path = self.sst_path(chunk_id);
        write_file_atomic(&path, &data)
    }
}

struct WalState {
    seg_seq: u64,
    file: Option<File>,
}

struct FileWalSink {
    wal_dir: PathBuf,
    suppress: AtomicBool,
    state: Mutex<WalState>,
}

impl FileWalSink {
    fn new(wal_dir: PathBuf, initial_seg_seq: u64) -> Self {
        Self {
            wal_dir,
            suppress: AtomicBool::new(false),
            state: Mutex::new(WalState {
                seg_seq: initial_seg_seq,
                file: None,
            }),
        }
    }

    fn set_suppress(&self, suppress: bool) {
        self.suppress.store(suppress, Ordering::Relaxed);
    }

    fn current_seg_seq(&self) -> Result<u64, CliError> {
        let g = self
            .state
            .lock()
            .map_err(|_| CliError::Storage("WAL sink lock poisoned".to_string()))?;
        Ok(g.seg_seq)
    }

    fn rotate_after_checkpoint(&self, next_seg_seq: u64) -> Result<(), CliError> {
        let mut g = self
            .state
            .lock()
            .map_err(|_| CliError::Storage("WAL sink lock poisoned".to_string()))?;
        if let Some(f) = g.file.take() {
            f.sync_data()?;
        }
        g.seg_seq = next_seg_seq;
        Ok(())
    }
}

impl WalSink for FileWalSink {
    fn append(&self, frame: &[u8]) -> Result<(), String> {
        if self.suppress.load(Ordering::Relaxed) {
            return Ok(());
        }
        if frame.len() > MAX_BATCH_BYTES {
            return Err(format!(
                "WAL frame length {} exceeds MAX_BATCH_BYTES ({MAX_BATCH_BYTES})",
                frame.len()
            ));
        }
        let len_u32 = u32::try_from(frame.len())
            .map_err(|_| "WAL frame length exceeds u32::MAX".to_string())?;
        let mut g = self
            .state
            .lock()
            .map_err(|_| "WAL sink lock poisoned".to_string())?;
        if g.file.is_none() {
            let path = self.wal_dir.join(format!("{:016x}.wal", g.seg_seq));
            let f = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
                .map_err(|e| format!("failed to open WAL '{}': {e}", path.display()))?;
            g.file = Some(f);
        }
        let Some(ref mut f) = g.file else {
            return Err("WAL file missing after open".to_string());
        };
        f.write_all(&len_u32.to_le_bytes())
            .and_then(|_| f.write_all(frame))
            .and_then(|_| f.sync_data())
            .map_err(|e| format!("failed to append WAL segment {}: {e}", g.seg_seq))?;
        Ok(())
    }
}

fn write_file_atomic(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let parent = path
        .parent()
        .ok_or_else(|| format!("path '{}' has no parent directory", path.display()))?;
    fs::create_dir_all(parent)
        .map_err(|e| format!("failed to create dir '{}': {e}", parent.display()))?;
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| format!("invalid file name '{}'", path.display()))?;
    let tmp = parent.join(format!(".{file_name}.tmp"));
    {
        let mut f = File::create(&tmp)
            .map_err(|e| format!("failed to create temp file '{}': {e}", tmp.display()))?;
        f.write_all(bytes)
            .and_then(|_| f.sync_all())
            .map_err(|e| format!("failed to write temp file '{}': {e}", tmp.display()))?;
    }
    fs::rename(&tmp, path).map_err(|e| {
        let _ = fs::remove_file(&tmp);
        format!(
            "failed to rename '{}' -> '{}': {e}",
            tmp.display(),
            path.display()
        )
    })?;
    let dir_f = File::open(parent)
        .map_err(|e| format!("failed to open parent dir '{}': {e}", parent.display()))?;
    dir_f
        .sync_all()
        .map_err(|e| format!("failed to sync parent dir '{}': {e}", parent.display()))?;
    Ok(())
}

fn list_wal_segments(wal_dir: &Path) -> Result<Vec<(u64, PathBuf)>, CliError> {
    if !wal_dir.exists() {
        return Ok(Vec::new());
    }
    let mut segs = Vec::new();
    for entry in fs::read_dir(wal_dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if let Some(hex) = name_str.strip_suffix(".wal") {
            if let Ok(seg_seq) = u64::from_str_radix(hex, 16) {
                segs.push((seg_seq, entry.path()));
            }
        }
    }
    segs.sort_by_key(|(seq, _)| *seq);
    Ok(segs)
}

fn turso_val_to_sql(val: &Value) -> SqlValue {
    match val {
        Value::Null => SqlValue::Null,
        Value::Numeric(Numeric::Integer(i)) => SqlValue::Int(*i),
        Value::Numeric(Numeric::Float(f)) => SqlValue::Real(f64::from(*f)),
        Value::Text(t) => SqlValue::Text(t.as_str().to_string()),
        Value::Blob(b) => SqlValue::Blob(b.clone()),
    }
}

fn is_schema_mutating_ddl(sql: &str) -> bool {
    let stripped = morzedb_sql::strip_leading_comments(sql).trim();
    let mut lexer = Lexer::new(stripped.as_bytes());
    while let Some(Ok(tok)) = lexer.next() {
        if tok.token_type == TokenType::TK_NONE || tok.token_type == TokenType::TK_EOF {
            continue;
        }
        return matches!(
            tok.token_type,
            TokenType::TK_CREATE | TokenType::TK_DROP | TokenType::TK_ALTER
        );
    }
    false
}

/// Embedded single-node database backed by local SST + `MDBC` v2 WAL files.
pub struct LocalDb {
    dir: PathBuf,
    wal_dir: PathBuf,
    chunk_store: Arc<FileChunkStore>,
    wal_sink: Arc<FileWalSink>,
    db: LaneDbHandle,
    manifest_gen: u64,
    flushed_wal_seg: u64,
    flushed_tx_seq: u64,
    schema_stmts: Vec<String>,
    replayed_dirty_cfs: Vec<u32>,
    truncated_tail_ignored: bool,
}

impl LocalDb {
    /// Open (or initialize) a local embedded database at `dir`.
    pub fn open(dir: &Path) -> Result<Self, CliError> {
        let sst_dir = dir.join("sst");
        let wal_dir = dir.join("wal");
        fs::create_dir_all(&sst_dir)?;
        fs::create_dir_all(&wal_dir)?;

        let manifest_path = dir.join(MANIFEST_FILE_NAME);
        let schema_log_path = dir.join(SCHEMA_LOG_NAME);
        let (manifest_gen, flushed_wal_seg, flushed_tx_seq, lsm_manifest, mut schema_stmts) =
            if manifest_path.exists() {
                let raw = fs::read(&manifest_path)?;
                let mfile = ShardManifestFile::decode(&raw)
                    .map_err(|e| CliError::Corrupt(format!("corrupt local manifest: {e}")))?;
                let lsm_m = LsmManifest::decode(&mfile.lsm_manifest_bytes)
                    .map_err(|e| CliError::Corrupt(format!("corrupt local LSM manifest: {e}")))?;
                let ddl_log: Vec<String> = if mfile.catalog_bytes.is_empty() {
                    Vec::new()
                } else {
                    serde_json::from_slice(&mfile.catalog_bytes)
                        .map_err(|e| CliError::Corrupt(format!("corrupt local catalog: {e}")))?
                };
                (
                    mfile.manifest_gen,
                    mfile.flushed_wal_seg,
                    mfile.flushed_tx_seq,
                    Some(lsm_m),
                    ddl_log,
                )
            } else {
                (0u64, 0u64, 0u64, None, Vec::new())
            };
        if schema_log_path.exists() {
            let raw = fs::read(&schema_log_path)?;
            let log: SchemaLog = serde_json::from_slice(&raw)
                .map_err(|e| CliError::Corrupt(format!("corrupt local schema log: {e}")))?;
            if log.manifest_gen >= manifest_gen {
                schema_stmts = log.stmts;
            }
        }

        let existing_segs = list_wal_segments(&wal_dir)?;
        let highest_existing_seg = existing_segs.last().map(|(s, _)| *s).unwrap_or(0);
        let initial_wal_seg = highest_existing_seg.max(flushed_wal_seg).saturating_add(1);

        let chunk_store = Arc::new(FileChunkStore { sst_dir });
        let wal_sink = Arc::new(FileWalSink::new(wal_dir.clone(), initial_wal_seg));
        let mut lsm_cfg = LsmConfig::default();
        if let Some(ref m) = lsm_manifest {
            lsm_cfg.num_levels = m.levels.len().max(1);
        }

        // SAFETY: `LocalDb` is strictly single-threaded (`!Sync` via `LaneDbHandle`).
        let db = unsafe { LaneDbHandle::open(lsm_cfg, chunk_store.clone(), wal_sink.clone()) }
            .map_err(|e| CliError::Storage(format!("failed to open local DB engine: {e}")))?;

        if let Some(m) = lsm_manifest {
            db.engine
                .install_manifest(m)
                .map_err(|e| CliError::Storage(format!("failed to install manifest: {e}")))?;
        }

        // Restore schema DDL with WAL append suppressed so we do not duplicate frames.
        wal_sink.set_suppress(true);
        let mut restore_err = None;
        for ddl in &schema_stmts {
            if let Err(e) = db.execute(ddl) {
                restore_err = Some(format!("failed to restore schema '{ddl}': {e}"));
                break;
            }
        }
        wal_sink.set_suppress(false);
        if let Some(msg) = restore_err {
            return Err(CliError::Corrupt(msg));
        }

        // Replay WAL segments >= flushed_wal_seg strictly in ascending order.
        let mut truncated_tail_ignored = false;
        let mut last_tx_seq = flushed_tx_seq;
        let replay_segs: Vec<(u64, PathBuf)> = existing_segs
            .into_iter()
            .filter(|(seq, _)| *seq >= flushed_wal_seg)
            .collect();

        let mut recovered_schema = schema_stmts;
        for (idx, (seg_seq, path)) in replay_segs.iter().enumerate() {
            let is_highest = idx + 1 == replay_segs.len();
            let raw = fs::read(path)?;
            let mut frames: Vec<&[u8]> = Vec::new();
            let mut off = 0usize;
            while off < raw.len() {
                if off + WAL_RECORD_HEADER_LEN > raw.len() {
                    if is_highest {
                        truncated_tail_ignored = true;
                        break;
                    }
                    return Err(CliError::Corrupt(format!(
                        "truncated WAL header in non-final segment {seg_seq} ({})",
                        path.display()
                    )));
                }
                let frame_len =
                    u32::from_le_bytes([raw[off], raw[off + 1], raw[off + 2], raw[off + 3]])
                        as usize;
                if frame_len == 0 {
                    if is_highest && off + WAL_RECORD_HEADER_LEN == raw.len() {
                        truncated_tail_ignored = true;
                        break;
                    }
                    return Err(CliError::Corrupt(format!(
                        "invalid zero WAL frame length in segment {seg_seq}"
                    )));
                }
                if frame_len > MAX_BATCH_BYTES {
                    return Err(CliError::Corrupt(format!(
                        "invalid WAL frame length {frame_len} in segment {seg_seq}"
                    )));
                }
                let start = off + WAL_RECORD_HEADER_LEN;
                let end = start.checked_add(frame_len).ok_or_else(|| {
                    CliError::Corrupt("WAL frame offset overflow".to_string())
                })?;
                if end > raw.len() {
                    if is_highest {
                        truncated_tail_ignored = true;
                        break;
                    }
                    return Err(CliError::Corrupt(format!(
                        "truncated WAL payload in non-final segment {seg_seq} ({})",
                        path.display()
                    )));
                }
                let slice = &raw[start..end];
                let is_final_frame = end == raw.len();
                if let Err(err) = decode_batch_ref(slice) {
                    if is_highest && is_final_frame {
                        truncated_tail_ignored = true;
                        break;
                    }
                    return Err(CliError::Corrupt(format!(
                        "mid-log WAL corruption in segment {seg_seq}: {err}"
                    )));
                }
                frames.push(slice);
                off = end;
            }

            if !frames.is_empty() {
                let summary = db
                    .engine
                    .replay_wal(&frames, flushed_tx_seq, false)
                    .map_err(|e| CliError::Corrupt(e.to_string()))?;
                if summary.last_tx_seq > last_tx_seq {
                    last_tx_seq = summary.last_tx_seq;
                }
            }
        }

        // Reload sqlite_schema entries stored in WAL after replay so
        // uncheckpointed DDL (including dropping all tables) is reflected accurately.
        if let Ok(rows) = db.query_rows(
            "SELECT sql FROM sqlite_schema WHERE sql IS NOT NULL AND type IN ('table','index','trigger','view') ORDER BY rowid",
        ) {
            let mut seen = Vec::new();
            for r in rows {
                if let Some(Value::Text(t)) = r.first() {
                    seen.push(t.as_str().to_string());
                }
            }
            if !seen.is_empty() || recovered_schema.is_empty() {
                recovered_schema = seen;
            }
        }

        let replayed_dirty_cfs = db
            .engine
            .dirty_cf_ids()
            .map_err(|e| CliError::Storage(e.to_string()))?;

        db.engine
            .set_next_tx_seq(last_tx_seq.saturating_add(1))
            .map_err(|e| CliError::Storage(e.to_string()))?;

        // Track current WAL seg_seq so subsequent writes continue monotonically.
        wal_sink.rotate_after_checkpoint(initial_wal_seg)?;

        Ok(Self {
            dir: dir.to_path_buf(),
            wal_dir,
            chunk_store,
            wal_sink,
            db,
            manifest_gen,
            flushed_wal_seg,
            flushed_tx_seq,
            schema_stmts: recovered_schema,
            replayed_dirty_cfs,
            truncated_tail_ignored,
        })
    }

    /// Return `true` if a truncated or corrupt final WAL tail was skipped on open.
    pub fn truncated_tail_ignored(&self) -> bool {
        self.truncated_tail_ignored
    }

    /// Execute a single SQL statement locally and return rows or affected count.
    pub fn execute_statement(&mut self, sql: &str) -> Result<LocalExecOutput, CliError> {
        let route = classify_sql(sql)?;
        match route {
            SqlRoute::Forbidden => {
                return Err(CliError::Sql(format!(
                    "statement not permitted in morzedb-cli: {sql}"
                )));
            }
            SqlRoute::Query => {
                let (cols, raw_rows) = self
                    .db
                    .query_rows_with_columns(sql)
                    .map_err(|e| CliError::Sql(e.to_string()))?;
                let rows = raw_rows
                    .into_iter()
                    .map(|r| r.iter().map(turso_val_to_sql).collect())
                    .collect();
                return Ok(LocalExecOutput::Rows {
                    columns: cols,
                    rows,
                });
            }
            SqlRoute::Exec | SqlRoute::Ddl | SqlRoute::TxControl => {}
        }

        let mut stmt = self
            .db
            .conn
            .prepare(sql)
            .map_err(|e| CliError::Sql(e.to_string()))?;
        let col_count = stmt.num_columns();
        let cols: Vec<String> = (0..col_count)
            .map(|i| stmt.get_column_name(i).into_owned())
            .collect();
        let mut rows = Vec::new();
        if col_count > 0 {
            stmt.run_with_row_callback(|row| {
                rows.push(row.get_values().map(turso_val_to_sql).collect());
                Ok(())
            })
            .map_err(|e| CliError::Sql(e.to_string()))?;
        } else {
            stmt.run_ignore_rows()
                .map_err(|e| CliError::Sql(e.to_string()))?;
        }
        let rows_affected = self.db.conn.changes().max(0) as u64;
        let last_insert_rowid = self.db.conn.last_insert_rowid();

        if route == SqlRoute::Ddl && is_schema_mutating_ddl(sql) {
            self.schema_stmts.push(sql.trim().to_string());
            let log = SchemaLog {
                manifest_gen: self.manifest_gen,
                stmts: self.schema_stmts.clone(),
            };
            let schema_bytes = serde_json::to_vec(&log)
                .map_err(|e| CliError::Storage(format!("failed to encode local schema log: {e}")))?;
            write_file_atomic(&self.dir.join(SCHEMA_LOG_NAME), &schema_bytes)
                .map_err(CliError::Storage)?;
        }

        if col_count > 0 {
            Ok(LocalExecOutput::Rows {
                columns: cols,
                rows,
            })
        } else {
            Ok(LocalExecOutput::Exec {
                rows_affected,
                last_insert_rowid,
            })
        }
    }

    /// Execute one or more SQL statements (respecting trigger bodies) and format output.
    pub fn execute_script(&mut self, sql: &str, fmt: OutputFormat) -> Result<String, CliError> {
        let stmts = split_sql_statements(sql)?;
        let mut out = String::new();
        for stmt in stmts {
            match self.execute_statement(&stmt)? {
                LocalExecOutput::Rows { columns, rows } => {
                    out.push_str(
                        &format_query_result(&columns, &rows, fmt).map_err(CliError::Sql)?,
                    );
                }
                LocalExecOutput::Exec {
                    rows_affected,
                    last_insert_rowid,
                } => {
                    out.push_str(
                        &format_exec_result(rows_affected, last_insert_rowid, fmt)
                            .map_err(CliError::Sql)?,
                    );
                }
            }
        }
        Ok(out)
    }

    /// Flush all non-empty memtables into SSTs, atomically commit `manifest.mdmf`,
    /// and remove obsolete WAL segments so log replay remains bounded.
    pub fn checkpoint(&mut self) -> Result<LocalCheckpointReport, CliError> {
        let cur_wal_seg = self.wal_sink.current_seg_seq()?;
        let next_tx_seq = self
            .db
            .engine
            .next_tx_seq()
            .map_err(|e| CliError::Storage(e.to_string()))?;
        let committed_tx_seq = next_tx_seq.saturating_sub(1);

        let mut cf_ids = self
            .db
            .engine
            .dirty_cf_ids()
            .map_err(|e| CliError::Storage(e.to_string()))?;
        if !cf_ids.contains(&0) {
            cf_ids.push(0);
        }
        for &cid in &self.replayed_dirty_cfs {
            if !cf_ids.contains(&cid) {
                cf_ids.push(cid);
            }
        }
        // Also flush any column family that has live memtable bytes after replay.
        let extra_cf_ids = self
            .db
            .engine
            .with_lsm(|lsm| lsm.manifest().cf_ids())
            .map_err(|e| CliError::Storage(e.to_string()))?;
        for cid in extra_cf_ids {
            if !cf_ids.contains(&cid) {
                cf_ids.push(cid);
            }
        }
        cf_ids.sort_unstable();
        cf_ids.dedup();

        // Snapshot schema from sqlite_schema so persisted catalog stays exact,
        // including when all tables have been dropped (`rows.is_empty()`).
        let persisted_schema = match self.db.query_rows(
            "SELECT sql FROM sqlite_schema WHERE sql IS NOT NULL AND type IN ('table','index','trigger','view') ORDER BY rowid",
        ) {
            Ok(rows) => rows
                .into_iter()
                .filter_map(|r| match r.into_iter().next() {
                    Some(Value::Text(t)) => Some(t.as_str().to_string()),
                    _ => None,
                })
                .collect::<Vec<String>>(),
            Err(_) => self.schema_stmts.clone(),
        };

        // Materialize pending ClearPrefix tombstones into active MemTables
        // before freezing so WAL truncation never resurrects dropped table rows.
        let cleared = self
            .db
            .engine
            .snapshot_cleared_prefixes()
            .map_err(|e| CliError::Storage(e.to_string()))?;

        // Drain ALL frozen memtables per CF, writing each SST durably before
        // committing it into the in-memory manifest.
        let new_flushed_tx_seq = committed_tx_seq.max(self.flushed_tx_seq);
        let mut ssts_written = 0usize;
        let chunk_store = Arc::clone(&self.chunk_store);
        let new_lsm_bytes = self
            .db
            .engine
            .with_lsm_mut_no_bump(|lsm| -> Result<Vec<u8>, String> {
                if !cleared.is_empty() {
                    let touched = materialize_cleared_prefixes_into_lsm(
                        lsm,
                        chunk_store.as_ref(),
                        &cleared,
                        new_flushed_tx_seq,
                    )?;
                    for cid in touched {
                        if !cf_ids.contains(&cid) {
                            cf_ids.push(cid);
                        }
                    }
                    cf_ids.sort_unstable();
                    cf_ids.dedup();
                }
                for &cf_id in &cf_ids {
                    if lsm.active_memtable_bytes(cf_id) > 0 {
                        lsm.freeze_memtable_cf(cf_id);
                    }
                    while lsm.memtable_bytes(cf_id) > 0 {
                        let next_seq = lsm.manifest().next_sst_id.max(1);
                        let fid = SstFileId::new(0, 1, next_seq)
                            .map_err(|e| format!("invalid SST file id: {e}"))?;
                        let Some((meta, bytes)) =
                            lsm.build_l0_sst_cf(cf_id, fid.chunk_lo(), fid.chunk_hi())
                        else {
                            break;
                        };
                        chunk_store.put_chunk(meta.chunk_id_128(), bytes)?;
                        lsm.commit_flush_cf(cf_id, meta, new_flushed_tx_seq);
                        ssts_written += 1;
                    }
                }
                Ok(lsm.manifest().encode())
            })
            .map_err(|e| CliError::Storage(e.to_string()))?
            .map_err(CliError::Storage)?;

        for &cf_id in &cf_ids {
            self.db
                .engine
                .reset_cf_memtable_bytes(cf_id)
                .map_err(|e| CliError::Storage(e.to_string()))?;
        }

        let new_gen = self.manifest_gen.saturating_add(1);
        let new_flushed_wal_seg = cur_wal_seg.saturating_add(1);
        let catalog_bytes = serde_json::to_vec(&persisted_schema)
            .map_err(|e| CliError::Storage(format!("failed to encode local catalog: {e}")))?;
        let mfile = ShardManifestFile {
            manifest_gen: new_gen,
            flushed_wal_seg: new_flushed_wal_seg,
            flushed_tx_seq: new_flushed_tx_seq,
            lsm_manifest_bytes: new_lsm_bytes,
            catalog_bytes,
        };
        let encoded = mfile
            .encode()
            .map_err(|e| CliError::Storage(format!("failed to encode local manifest: {e}")))?;
        let manifest_path = self.dir.join(MANIFEST_FILE_NAME);
        write_file_atomic(&manifest_path, &encoded).map_err(CliError::Storage)?;
        self.db
            .engine
            .prune_flushed_cleared_prefixes(&cleared)
            .map_err(|e| CliError::Storage(e.to_string()))?;
        let schema_log_path = self.dir.join(SCHEMA_LOG_NAME);
        match fs::remove_file(&schema_log_path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(CliError::Io(e)),
        }

        // Rotate WAL sink before deleting old segments.
        self.wal_sink.rotate_after_checkpoint(new_flushed_wal_seg)?;

        let mut wal_segments_removed = 0usize;
        for (seq, path) in list_wal_segments(&self.wal_dir)? {
            if seq < new_flushed_wal_seg {
                if fs::remove_file(&path).is_ok() {
                    wal_segments_removed += 1;
                }
            }
        }

        self.manifest_gen = new_gen;
        self.flushed_wal_seg = new_flushed_wal_seg;
        self.flushed_tx_seq = new_flushed_tx_seq;
        self.schema_stmts = persisted_schema;
        self.replayed_dirty_cfs.clear();

        Ok(LocalCheckpointReport {
            manifest_gen: new_gen,
            flushed_wal_seg: new_flushed_wal_seg,
            flushed_tx_seq: new_flushed_tx_seq,
            ssts_written,
            wal_segments_removed,
        })
    }

    /// Return the path to the local database directory.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Return the active WAL segment sequence number.
    pub fn current_wal_seg(&self) -> Result<u64, CliError> {
        self.wal_sink.current_seg_seq()
    }
}

/// Interactive `BufRead` REPL over [`LocalDb`] (no external line-editor deps).
pub fn run_local_repl<R: BufRead, W: Write>(
    db: &mut LocalDb,
    reader: R,
    writer: &mut W,
    mut format: OutputFormat,
) -> Result<(), CliError> {
    let mut buf = StatementBuffer::new();
    for line_res in reader.lines() {
        let line = line_res?;
        let trimmed = line.trim();
        if buf.is_empty() && trimmed.starts_with('.') {
            match trimmed {
                ".quit" | ".exit" => return Ok(()),
                ".help" => {
                    writeln!(
                        writer,
                        "Commands: .tables .checkpoint .format <table|json|csv> .help .quit"
                    )?;
                }
                ".tables" => {
                    match db.execute_script(
                        "SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name;",
                        format,
                    ) {
                        Ok(out) => write!(writer, "{out}")?,
                        Err(e) => writeln!(writer, "error: {e}")?,
                    }
                }
                ".checkpoint" => match db.checkpoint() {
                    Ok(rep) => {
                        writeln!(
                            writer,
                            "checkpoint ok gen={} ssts={} wal_removed={} flushed_wal_seg={}",
                            rep.manifest_gen,
                            rep.ssts_written,
                            rep.wal_segments_removed,
                            rep.flushed_wal_seg
                        )?;
                    }
                    Err(e) => writeln!(writer, "error: {e}")?,
                },
                _ if trimmed.starts_with(".format ") => {
                    let arg = trimmed.trim_start_matches(".format ").trim();
                    match arg.parse::<OutputFormat>() {
                        Ok(f) => {
                            format = f;
                            writeln!(writer, "format set to {arg}")?;
                        }
                        Err(e) => writeln!(writer, "error: {e}")?,
                    }
                }
                other => writeln!(writer, "error: unknown command '{other}'")?,
            }
            writer.flush()?;
            continue;
        }

        let completed = buf.push_line(&line)?;
        for stmt in completed {
            match db.execute_script(&stmt, format) {
                Ok(out) => write!(writer, "{out}")?,
                Err(e) => writeln!(writer, "error: {e}")?,
            }
        }
        writer.flush()?;
    }

    for stmt in buf.finish()? {
        match db.execute_script(&stmt, format) {
            Ok(out) => write!(writer, "{out}")?,
            Err(e) => writeln!(writer, "error: {e}")?,
        }
    }
    writer.flush()?;
    Ok(())
}
