//! Interactive SQL shell, local embedded mode, cluster execution, and
//! metadata `fsck` library for `morzedb-cli`.

pub mod classify;
pub mod cluster;
pub mod format;
pub mod fsck;
pub mod local;

use thiserror::Error;

pub use classify::{classify_sql, split_sql_statements, SqlRoute, StatementBuffer};
pub use cluster::{run_cluster_repl, ClusterSession};
pub use format::{format_exec_result, format_query_result, format_sql_value, OutputFormat};
pub use fsck::{check_db_metadata, FsckIssue, FsckReport, FsckSeverity, LFS_FSCK_NOTE};
pub use local::{run_local_repl, LocalCheckpointReport, LocalDb, LocalExecOutput};

/// Errors surfaced by `morzedb-cli` operations.
#[derive(Debug, Error)]
pub enum CliError {
    #[error("usage error: {0}")]
    Usage(String),
    #[error("SQL error: {0}")]
    Sql(String),
    #[error("client error: {0}")]
    Client(String),
    #[error("storage error: {0}")]
    Storage(String),
    #[error("corrupt local state: {0}")]
    Corrupt(String),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}
