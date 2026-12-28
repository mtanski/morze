//! Extended SQL DDL parser, table-group catalog, UDF helpers, and local
//! multi-CF tablet engine for `morzedb`.

pub mod catalog;
pub mod ddl;
pub mod tablet;
pub mod udf;

use morze_lsm::{LsmError, ManifestError};
use morzedb_turso_lsm::memcmp::KeyError;
use thiserror::Error;

pub use catalog::{
    parse_strict_column_type, validate_split_key_for_group, Catalog, LocalIndexMeta,
    ShardStrategy, TableGroupMeta, TableMeta, TablePlacement, MAX_TABLE_ID, MIN_INLINED_TABLE_ID,
};
pub use ddl::{
    parse_statement, parse_statements, split_statements, CompactShardStmt, CreateTableGroupStmt,
    CreateTableStmt, DropTableStmt, MorzeStmt, SplitAtStmt, TruncateTableStmt,
};
pub use tablet::{ExecResult, LocalTablet, QueryCell, SharedSstRefs};
pub use udf::morze_next_prefix;

/// Quotes a SQL identifier with double quotes, escaping embedded double quotes.
pub fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Strips leading ASCII whitespace, `--` line comments, and `/* ... */` block comments.
///
/// Matches SQLite/`turso_parser` semantics: block comments do not nest and end at the first `*/`.
pub fn strip_leading_comments(mut s: &str) -> &str {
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

/// Errors produced by `morzedb-sql` parsing, catalog validation, or tablet execution.
#[derive(Debug, Error)]
pub enum SqlError {
    #[error("parse error: {0}")]
    Parse(String),
    #[error("catalog error: {0}")]
    Catalog(String),
    #[error("key encoding error: {0}")]
    Key(String),
    #[error("key codec error: {0}")]
    KeyCodec(#[from] KeyError),
    #[error("lsm error: {0}")]
    Lsm(String),
    #[error("lsm core error: {0}")]
    LsmCore(#[from] LsmError),
    #[error("manifest error: {0}")]
    Manifest(#[from] ManifestError),
    #[error("sql engine error: {0}")]
    Engine(String),
}

#[cfg(test)]
mod tests {
    use super::{quote_ident, strip_leading_comments};

    #[test]
    fn quote_ident_escapes_embedded_quotes() {
        assert_eq!(quote_ident("users"), "\"users\"");
        assert_eq!(quote_ident("a\"b"), "\"a\"\"b\"");
        assert_eq!(quote_ident("\""), "\"\"\"\"");
        assert_eq!(quote_ident(""), "\"\"");
    }

    #[test]
    fn strip_leading_comments_non_nesting_and_unterminated() {
        assert_eq!(strip_leading_comments("  SELECT 1"), "SELECT 1");
        assert_eq!(strip_leading_comments("-- comment\nSELECT 1"), "SELECT 1");
        assert_eq!(strip_leading_comments("/* a */ -- b\nBEGIN"), "BEGIN");
        assert_eq!(strip_leading_comments("/* a */ /* b */COMMIT"), "COMMIT");
        assert_eq!(
            strip_leading_comments("/* outer /* inner */ still comment */ SELECT 1"),
            "still comment */ SELECT 1"
        );
        assert_eq!(
            strip_leading_comments("/* outer /* inner */ SELECT 1"),
            "SELECT 1"
        );
        assert_eq!(strip_leading_comments("/*/*/SELECT 1"), "SELECT 1");
        assert_eq!(strip_leading_comments("-- trailing no newline"), "");
        assert_eq!(strip_leading_comments("/* unterminated"), "");
        assert_eq!(strip_leading_comments("   \t\n  "), "");
    }
}
