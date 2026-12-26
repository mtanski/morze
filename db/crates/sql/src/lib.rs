//! Extended SQL DDL parser, table-group catalog, UDF helpers, and local
//! multi-CF tablet engine for `morzedb`.

pub mod catalog;
pub mod ddl;
pub mod tablet;
pub mod udf;

use thiserror::Error;

pub use catalog::{
    validate_split_key_for_group, Catalog, LocalIndexMeta, ShardStrategy, TableGroupMeta,
    TableMeta, TablePlacement,
};
pub use ddl::{
    parse_statement, parse_statements, CompactShardStmt, CreateTableGroupStmt, CreateTableStmt,
    DropTableStmt, MorzeStmt, SplitAtStmt, TruncateTableStmt,
};
pub use tablet::{ExecResult, LocalTablet, QueryCell, SharedSstRefs};
pub use udf::{morze_next_prefix, morze_u128_cmp, morze_u128_cmp_be, morze_u128_cmp_le, morze_xxh3};

/// Errors produced by `morzedb-sql` parsing, catalog validation, or tablet execution.
#[derive(Debug, Error)]
pub enum SqlError {
    #[error("parse error: {0}")]
    Parse(String),
    #[error("catalog error: {0}")]
    Catalog(String),
    #[error("key encoding error: {0}")]
    Key(String),
    #[error("lsm error: {0}")]
    Lsm(String),
    #[error("sql engine error: {0}")]
    Engine(String),
}
