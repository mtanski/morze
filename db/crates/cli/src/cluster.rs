//! Cluster SQL session and `BufRead` REPL backed by [`MorzeDbClient`].

use std::io::{BufRead, Write};

use morzedb_client::{DbClientConfig, MorzeDbClient};

use crate::classify::{classify_sql, split_sql_statements, SqlRoute, StatementBuffer};
use crate::format::{format_exec_result, format_query_result, OutputFormat};
use crate::CliError;

const DEFAULT_QUERY_PAGE_SIZE: u32 = 256;

/// Cluster SQL session over `shinkansen` UDP via [`MorzeDbClient`].
pub struct ClusterSession {
    client: MorzeDbClient,
    shard_id: u64,
    group_name: String,
    format: OutputFormat,
}

impl ClusterSession {
    /// Connect to a `morzedb` cluster and validate `config`.
    pub fn connect(
        config: DbClientConfig,
        shard_id: u64,
        group_name: impl Into<String>,
        format: OutputFormat,
    ) -> Result<Self, CliError> {
        let client = MorzeDbClient::connect(config).map_err(|e| CliError::Client(e.to_string()))?;
        Ok(Self {
            client,
            shard_id,
            group_name: group_name.into(),
            format,
        })
    }

    /// Borrow the underlying [`MorzeDbClient`].
    pub fn client(&mut self) -> &mut MorzeDbClient {
        &mut self.client
    }

    /// Refresh routing metadata from seed peers.
    pub fn refresh_routes(&mut self) -> Result<(), CliError> {
        self.client
            .refresh_routes()
            .map_err(|e| CliError::Client(e.to_string()))
    }

    /// Execute one classified SQL statement against the cluster.
    pub fn execute_statement(&mut self, sql: &str) -> Result<String, CliError> {
        let route = classify_sql(sql)?;
        match route {
            SqlRoute::Forbidden => Err(CliError::Sql(format!(
                "statement not permitted in morzedb-cli: {sql}"
            ))),
            SqlRoute::TxControl => Err(CliError::Sql(
                "interactive transaction control statements are not yet supported in stateless \
                 single-statement CLI mode; use a single statement or batch file"
                    .to_string(),
            )),
            SqlRoute::Query => {
                let res = self
                    .client
                    .query_all(self.shard_id, sql, Vec::new(), DEFAULT_QUERY_PAGE_SIZE)
                    .map_err(|e| CliError::Client(e.to_string()))?;
                let cols: Vec<String> = res.columns.iter().cloned().collect();
                let rows: Vec<Vec<morzedb_proto::SqlValue>> =
                    res.rows.into_iter().map(|r| r.into_values()).collect();
                format_query_result(&cols, &rows, self.format).map_err(CliError::Sql)
            }
            SqlRoute::Exec => {
                let res = self
                    .client
                    .exec(self.shard_id, sql, Vec::new())
                    .map_err(|e| CliError::Client(e.to_string()))?;
                format_exec_result(res.rows_affected, res.last_insert_rowid, self.format)
                    .map_err(CliError::Sql)
            }
            SqlRoute::Ddl => {
                let version = self
                    .client
                    .ddl(&self.group_name, sql)
                    .map_err(|e| CliError::Client(e.to_string()))?;
                Ok(format!(
                    "DDL OK (group={}, schema_version={version})\n",
                    self.group_name
                ))
            }
        }
    }

    /// Execute a SQL script containing one or more statements.
    pub fn execute_script(&mut self, sql: &str) -> Result<String, CliError> {
        let stmts = split_sql_statements(sql)?;
        let mut out = String::new();
        for stmt in stmts {
            out.push_str(&self.execute_statement(&stmt)?);
        }
        Ok(out)
    }

    /// Format the cached route table for `.routes`.
    pub fn format_routes(&mut self) -> Result<String, CliError> {
        self.client
            .refresh_routes()
            .map_err(|e| CliError::Client(e.to_string()))?;
        let routes = self.client.route_table().all_routes();
        let cols = vec![
            "shard_id".to_string(),
            "group_id".to_string(),
            "owner_node_id".to_string(),
            "owner_lane".to_string(),
            "owner_addr".to_string(),
            "route_epoch".to_string(),
            "state".to_string(),
        ];
        let rows = routes
            .into_iter()
            .map(|r| {
                vec![
                    morzedb_proto::SqlValue::Int(r.shard_id as i64),
                    morzedb_proto::SqlValue::Int(r.group_id as i64),
                    morzedb_proto::SqlValue::Int(r.owner_node_id as i64),
                    morzedb_proto::SqlValue::Int(r.owner_lane as i64),
                    morzedb_proto::SqlValue::Text(r.owner_addr.clone()),
                    morzedb_proto::SqlValue::Int(r.route_epoch as i64),
                    morzedb_proto::SqlValue::Text(r.state.clone()),
                ]
            })
            .collect::<Vec<_>>();
        format_query_result(&cols, &rows, self.format).map_err(CliError::Sql)
    }

    /// Trigger a cluster compaction / checkpoint request on the active shard.
    pub fn checkpoint_active_shard(&mut self) -> Result<String, CliError> {
        let rep = self
            .client
            .compact_shard(self.shard_id, None, false, false)
            .map_err(|e| CliError::Client(e.to_string()))?;
        Ok(format!(
            "compact ok shard={} files_compacted={} bytes_rewritten={}\n",
            self.shard_id, rep.files_compacted, rep.bytes_rewritten
        ))
    }
}

/// Interactive `BufRead` REPL over [`ClusterSession`] (zero `rustyline`).
pub fn run_cluster_repl<R: BufRead, W: Write>(
    session: &mut ClusterSession,
    reader: R,
    writer: &mut W,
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
                        "Commands: .tables .routes .checkpoint .shard <id> .group <name> \
                         .format <table|json|csv> .help .quit"
                    )?;
                }
                ".tables" => {
                    match session.execute_statement(
                        "SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name;",
                    ) {
                        Ok(out) => write!(writer, "{out}")?,
                        Err(e) => writeln!(writer, "error: {e}")?,
                    }
                }
                ".routes" => match session.format_routes() {
                    Ok(out) => write!(writer, "{out}")?,
                    Err(e) => writeln!(writer, "error: {e}")?,
                },
                ".checkpoint" => match session.checkpoint_active_shard() {
                    Ok(out) => write!(writer, "{out}")?,
                    Err(e) => writeln!(writer, "error: {e}")?,
                },
                _ if trimmed.starts_with(".shard ") => {
                    let arg = trimmed.trim_start_matches(".shard ").trim();
                    match arg.parse::<u64>() {
                        Ok(id) if id > 0 => {
                            session.shard_id = id;
                            writeln!(writer, "active shard set to {id}")?;
                        }
                        _ => writeln!(writer, "error: invalid shard id '{arg}'")?,
                    }
                }
                _ if trimmed.starts_with(".group ") => {
                    let arg = trimmed.trim_start_matches(".group ").trim();
                    if arg.is_empty() {
                        writeln!(writer, "error: group name must not be empty")?;
                    } else {
                        session.group_name = arg.to_string();
                        writeln!(writer, "active group set to '{arg}'")?;
                    }
                }
                _ if trimmed.starts_with(".format ") => {
                    let arg = trimmed.trim_start_matches(".format ").trim();
                    match arg.parse::<OutputFormat>() {
                        Ok(f) => {
                            session.format = f;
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
            match session.execute_statement(&stmt) {
                Ok(out) => write!(writer, "{out}")?,
                Err(e) => writeln!(writer, "error: {e}")?,
            }
        }
        writer.flush()?;
    }

    for stmt in buf.finish()? {
        match session.execute_statement(&stmt) {
            Ok(out) => write!(writer, "{out}")?,
            Err(e) => writeln!(writer, "error: {e}")?,
        }
    }
    writer.flush()?;
    Ok(())
}
