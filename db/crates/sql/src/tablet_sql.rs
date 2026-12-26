//! SQL statement execution and query result conversion for [`LocalTablet`].

use std::collections::BTreeSet;

use morzedb_turso_lsm::store::drive_cursor_op;
use morzedb_turso_lsm::MorzeDbLocal;
use turso_core::Value;

use super::{ExecResult, LocalTablet, QueryCell};
use crate::catalog::{ShardStrategy, TablePlacement};
use crate::ddl::{parse_statements, MorzeStmt};
use crate::SqlError;

impl LocalTablet {
    pub fn execute_sql(&mut self, sql: &str) -> Result<Vec<ExecResult>, SqlError> {
        let stmts = parse_statements(sql)?;
        let mut results = Vec::with_capacity(stmts.len());
        for stmt in stmts {
            match stmt {
                MorzeStmt::CreateTableGroup(g) => {
                    self.catalog.create_table_group(&g.name, g.strategy)?;
                    results.push(ExecResult::Ok);
                }
                MorzeStmt::CreateTable(ct) => {
                    if let Some(ref parent_name) = ct.interleave_parent {
                        let already_exists =
                            ct.if_not_exists && self.catalog.find_table(&ct.name).is_some();
                        if !already_exists {
                            let parent_info = if let Some(ref g) = ct.table_group {
                                self.catalog
                                    .get_table(g, parent_name)
                                    .map(|m| (g.as_str(), m.cf_id, m.name.clone()))
                            } else {
                                self.catalog
                                    .find_table(parent_name)
                                    .map(|(g, m)| (g, m.cf_id, m.name.clone()))
                            };
                            if let Some((pg, parent_cf_id, canonical_parent)) = parent_info {
                                if !self.catalog.is_cf_inlined(pg, parent_cf_id) {
                                    let lsm_has_rows = drive_cursor_op(
                                        &mut self.lsm,
                                        parent_cf_id,
                                        self.store.as_ref(),
                                        |c| c.seek_ge(&[]),
                                    )
                                    .map_err(SqlError::Lsm)?
                                    .is_some();
                                    let sql_has_rows = if !lsm_has_rows {
                                        if let Some(ref db) = self.sql_db {
                                            let q = format!(
                                                "SELECT 1 FROM {} LIMIT 1",
                                                crate::quote_ident(&canonical_parent)
                                            );
                                            !db.query_rows(&q)
                                                .map_err(|e| SqlError::Engine(e.to_string()))?
                                                .is_empty()
                                        } else {
                                            false
                                        }
                                    } else {
                                        false
                                    };
                                    if lsm_has_rows || sql_has_rows {
                                        return Err(SqlError::Catalog(format!(
                                            "cannot interleave '{}' in non-empty unprefixed parent table '{}'",
                                            ct.name, parent_name
                                        )));
                                    }
                                }
                            }
                        }
                    }
                    let prev_catalog = self.catalog.clone();
                    self.catalog.create_table(&ct)?;
                    let ddl = ct.normalized_sqlite_ddl.clone();
                    let exec_res = self.ensure_sql_db().and_then(|db| {
                        db.execute(&ddl)
                            .map_err(|e| SqlError::Engine(e.to_string()))
                    });
                    if let Err(err) = exec_res {
                        self.catalog = prev_catalog;
                        return Err(err);
                    }
                    results.push(ExecResult::Ok);
                }
                MorzeStmt::DropTable(dt) => {
                    let group_name = match self.catalog.find_table(&dt.name) {
                        Some((g, _)) => Some(g.to_string()),
                        None if dt.if_exists => None,
                        None => {
                            return Err(SqlError::Catalog(format!("unknown table '{}'", dt.name)));
                        }
                    };
                    let prev_catalog = self.catalog.clone();
                    let planned_ddl = if let Some(ref g) = group_name {
                        let mut trial = self.catalog.clone();
                        let removed = trial.drop_table(g, &dt.name)?;
                        if matches!(removed.placement, TablePlacement::ColocatedCf { .. }) {
                            drop(self.lock_shared_refs()?);
                        }
                        Some(removed.normalized_ddl)
                    } else {
                        None
                    };
                    let quoted_name = crate::quote_ident(&dt.name);
                    let drop_sql = if dt.if_exists {
                        format!("DROP TABLE IF EXISTS {quoted_name}")
                    } else {
                        format!("DROP TABLE {quoted_name}")
                    };
                    let db = self.ensure_sql_db()?;
                    db.execute(&drop_sql)
                        .map_err(|e| SqlError::Engine(e.to_string()))?;
                    let dropped_chunks = match group_name {
                        Some(g) => match self.drop_table(&g, &dt.name) {
                            Ok(chunks) => chunks,
                            Err(err) => {
                                self.catalog = prev_catalog;
                                if let Some(ddl) = planned_ddl.filter(|d| !d.trim().is_empty()) {
                                    if let Some(ref db) = self.sql_db {
                                        let _ = db.execute(&ddl);
                                    }
                                }
                                return Err(err);
                            }
                        },
                        None => Vec::new(),
                    };
                    results.push(ExecResult::DroppedChunks(dropped_chunks));
                }
                MorzeStmt::TruncateTable(tt) => {
                    let mut dropped_chunks = Vec::new();
                    let target = self
                        .catalog
                        .find_table(&tt.name)
                        .map(|(g, m)| {
                            let strategy = self
                                .catalog
                                .get_group(g)
                                .map(|gm| gm.strategy)
                                .unwrap_or(ShardStrategy::None);
                            (
                                g.to_string(),
                                strategy,
                                m.cf_id,
                                m.table_id,
                                m.partition_cols.len(),
                                m.placement.clone(),
                            )
                        })
                        .ok_or_else(|| SqlError::Catalog(format!("unknown table '{}'", tt.name)))?;
                    let (group, strategy, cf_id, table_id, part_col_count, placement) = target;
                    let is_inlined = matches!(placement, TablePlacement::Inlined { .. })
                        || self.catalog.is_cf_inlined(&group, cf_id);
                    if !is_inlined && matches!(placement, TablePlacement::ColocatedCf { .. }) {
                        drop(self.lock_shared_refs()?);
                    }
                    let quoted_name = crate::quote_ident(&tt.name);
                    let db = self.ensure_sql_db()?;
                    db.execute(&format!("DELETE FROM {quoted_name}"))
                        .map_err(|e| SqlError::Engine(e.to_string()))?;
                    if is_inlined {
                        self.delete_inlined_table_rows(
                            strategy,
                            cf_id,
                            table_id,
                            part_col_count,
                        )?;
                    } else if let TablePlacement::ColocatedCf { cf_id } = placement {
                        let shared_refs = std::sync::Arc::clone(&self.shared_refs);
                        let mut refs = shared_refs
                            .lock()
                            .map_err(|_| SqlError::Engine("shared_refs mutex poisoned".into()))?;
                        let removed = self.lsm.drop_cf(cf_id);
                        let mut seen = BTreeSet::new();
                        for s in removed {
                            let cid = s.chunk_id_128();
                            if seen.insert(cid) && refs.release(cid) {
                                dropped_chunks.push(cid);
                            }
                        }
                    }
                    results.push(ExecResult::DroppedChunks(dropped_chunks));
                }
                MorzeStmt::SplitAt(sp) => {
                    results.push(ExecResult::SplitRequested(sp));
                }
                MorzeStmt::CompactShard(cs) => {
                    results.push(ExecResult::CompactRequested(cs));
                }
                MorzeStmt::Sql(s) => {
                    let db = self.ensure_sql_db()?;
                    if stmt_returns_rows(&s) {
                        let rows = db
                            .query_rows(&s)
                            .map_err(|e| SqlError::Engine(e.to_string()))?;
                        results.push(ExecResult::Rows(rows));
                    } else {
                        db.execute(&s)
                            .map_err(|e| SqlError::Engine(e.to_string()))?;
                        results.push(ExecResult::Ok);
                    }
                }
            }
        }
        Ok(results)
    }

    pub fn query_table_cells(
        &mut self,
        sql: &str,
    ) -> Result<(Vec<String>, Vec<Vec<QueryCell>>), SqlError> {
        let db = self.ensure_sql_db()?;
        let (cols, raw_rows) = db
            .query_rows_with_columns(sql)
            .map_err(|e| SqlError::Engine(e.to_string()))?;
        let rows = raw_rows
            .into_iter()
            .map(|r| r.into_iter().map(value_to_query_cell).collect())
            .collect();
        Ok((cols, rows))
    }

    pub fn query_table_strings(
        &mut self,
        sql: &str,
    ) -> Result<(Vec<String>, Vec<Vec<String>>), SqlError> {
        let db = self.ensure_sql_db()?;
        let (cols, raw_rows) = db
            .query_rows_with_columns(sql)
            .map_err(|e| SqlError::Engine(e.to_string()))?;
        let rows = raw_rows
            .into_iter()
            .map(|r| r.iter().map(format_sql_value).collect())
            .collect();
        Ok((cols, rows))
    }

    pub(super) fn ensure_sql_db(&mut self) -> Result<&MorzeDbLocal, SqlError> {
        if self.sql_db.is_none() {
            let db =
                MorzeDbLocal::open_in_memory().map_err(|e| SqlError::Engine(e.to_string()))?;
            self.sql_db = Some(db);
        }
        Ok(self.sql_db.as_ref().expect("initialized"))
    }

    pub(super) fn rehydrate_sql_db(&mut self) -> Result<(), SqlError> {
        let ddls: Vec<String> = self
            .catalog
            .groups()
            .flat_map(|g| g.tables.values().map(|t| t.normalized_ddl.clone()))
            .filter(|ddl| !ddl.trim().is_empty())
            .collect();
        let db = self.ensure_sql_db()?;
        for ddl in ddls {
            db.execute(&ddl)
                .map_err(|e| SqlError::Engine(e.to_string()))?;
        }
        Ok(())
    }
}

fn stmt_returns_rows(sql: &str) -> bool {
    let stripped = crate::strip_leading_comments(sql);
    if stripped.starts_with('(') {
        return true;
    }
    let first_kw = stripped
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .next()
        .unwrap_or("");
    if first_kw.eq_ignore_ascii_case("SELECT")
        || first_kw.eq_ignore_ascii_case("WITH")
        || first_kw.eq_ignore_ascii_case("PRAGMA")
        || first_kw.eq_ignore_ascii_case("EXPLAIN")
        || first_kw.eq_ignore_ascii_case("VALUES")
    {
        return true;
    }
    let mut lexer = turso_parser::lexer::Lexer::new(stripped.as_bytes());
    while let Some(Ok(tok)) = lexer.next() {
        if tok.token_type == turso_parser::token::TokenType::TK_RETURNING {
            return true;
        }
    }
    false
}

fn value_to_query_cell(value: Value) -> QueryCell {
    match value {
        Value::Null => QueryCell::Null,
        Value::Numeric(turso_core::Numeric::Integer(i)) => QueryCell::Int(i),
        Value::Numeric(turso_core::Numeric::Float(f)) => QueryCell::Real(f64::from(f)),
        Value::Text(t) => QueryCell::Text(t.as_str().to_string()),
        Value::Blob(b) => QueryCell::Blob(b),
    }
}

fn format_sql_value(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Blob(bytes) => {
            let mut out = String::with_capacity(2 + bytes.len() * 2);
            out.push_str("0x");
            for b in bytes {
                use std::fmt::Write;
                let _ = write!(out, "{b:02x}");
            }
            out
        }
        other => other.to_string(),
    }
}
