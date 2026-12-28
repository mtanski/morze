//! Strict SQL statement splitting, multi-line REPL buffering, and read-only
//! vs mutating statement classification using `morzedb_sql` and `turso_parser`.

use morzedb_sql::{split_statements, strip_leading_comments};
use turso_parser::lexer::Lexer;
use turso_parser::token::TokenType;

use crate::CliError;

/// Routing decision for a single SQL statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlRoute {
    /// Strictly read-only query (`SELECT`, `VALUES`, read-only `WITH ... SELECT/VALUES`,
    /// or `EXPLAIN` over a strictly read-only query).
    Query,
    /// Mutating DML (`INSERT`, `UPDATE`, `DELETE`, `REPLACE`, `WITH ... <dml>`,
    /// or any statement containing `RETURNING`).
    Exec,
    /// Schema/DDL statement (`CREATE`, `DROP`, `ALTER`, `TRUNCATE`, `REINDEX`,
    /// `VACUUM`, `ANALYZE`).
    Ddl,
    /// Explicit transaction-control statement (`BEGIN`, `COMMIT`, `ROLLBACK`,
    /// `END`, `SAVEPOINT`, `RELEASE`).
    TxControl,
    /// Disallowed statement (`ATTACH`, `DETACH`, `LOAD_EXTENSION`).
    Forbidden,
}

#[derive(Debug, Clone, Copy)]
struct Tok<'a> {
    token_type: TokenType,
    text: &'a str,
}

impl<'a> Tok<'a> {
    fn eq_kw(&self, kw: &str) -> bool {
        self.text.eq_ignore_ascii_case(kw)
    }
}

fn lex_non_trivia(input: &str) -> Result<Vec<Tok<'_>>, CliError> {
    let mut lexer = Lexer::new(input.as_bytes());
    let mut offset = 0usize;
    let mut out = Vec::new();
    while let Some(res) = lexer.next() {
        let tok = res.map_err(|e| CliError::Sql(format!("SQL lex error: {e}")))?;
        let start = offset;
        let end = start
            .checked_add(tok.value.len())
            .ok_or_else(|| CliError::Sql("SQL lexer offset overflow".to_string()))?;
        offset = end;
        if tok.token_type == TokenType::TK_NONE || tok.token_type == TokenType::TK_EOF {
            continue;
        }
        let text = input
            .get(start..end)
            .ok_or_else(|| CliError::Sql("SQL lexer span out of bounds".to_string()))?;
        out.push(Tok {
            token_type: tok.token_type,
            text,
        });
    }
    Ok(out)
}

fn is_mutating_token(tt: TokenType) -> bool {
    matches!(
        tt,
        TokenType::TK_INSERT
            | TokenType::TK_UPDATE
            | TokenType::TK_DELETE
            | TokenType::TK_REPLACE
            | TokenType::TK_RETURNING
    )
}

fn is_ddl_token(tt: TokenType) -> bool {
    matches!(
        tt,
        TokenType::TK_CREATE
            | TokenType::TK_DROP
            | TokenType::TK_ALTER
            | TokenType::TK_REINDEX
            | TokenType::TK_VACUUM
            | TokenType::TK_ANALYZE
    )
}

fn is_forbidden_tok(tok: &Tok<'_>) -> bool {
    matches!(tok.token_type, TokenType::TK_ATTACH | TokenType::TK_DETACH)
        || tok.eq_kw("LOAD_EXTENSION")
}

fn is_read_only_pragma(args: &[Tok<'_>]) -> bool {
    if args.is_empty() {
        return false;
    }
    // Any assignment (`PRAGMA x = y`) is mutating.
    if args.iter().any(|t| t.token_type == TokenType::TK_EQ) {
        return false;
    }
    let has_parens = args.iter().any(|t| t.token_type == TokenType::TK_LP);
    let name = match args.get(1) {
        Some(t) if t.token_type == TokenType::TK_DOT => args.get(2).map(|n| n.text),
        _ => args.first().map(|n| n.text),
    };
    let Some(name) = name else {
        return false;
    };
    let lower = name.to_ascii_lowercase();
    if has_parens {
        return matches!(
            lower.as_str(),
            "table_info"
                | "table_xinfo"
                | "index_list"
                | "index_info"
                | "index_xinfo"
                | "foreign_key_list"
                | "integrity_check"
                | "quick_check"
        );
    }
    matches!(
        lower.as_str(),
        "table_info"
            | "table_xinfo"
            | "index_list"
            | "index_info"
            | "index_xinfo"
            | "foreign_key_list"
            | "database_list"
            | "collation_list"
            | "function_list"
            | "module_list"
            | "pragma_list"
            | "compile_options"
            | "page_size"
            | "page_count"
            | "user_version"
            | "schema_version"
            | "data_version"
            | "encoding"
            | "journal_mode"
            | "foreign_keys"
            | "integrity_check"
            | "quick_check"
    )
}

/// Split SQL text into individual trimmed non-empty statements using
/// `morzedb_sql::split_statements` (preserving `CREATE TRIGGER ... BEGIN ... END`
/// bodies and ignoring trailing comment-only chunks).
pub fn split_sql_statements(input: &str) -> Result<Vec<String>, CliError> {
    let parts = split_statements(input).map_err(|e| CliError::Sql(e.to_string()))?;
    let mut out = Vec::new();
    for part in parts {
        let stripped = strip_leading_comments(part).trim();
        if stripped.is_empty() {
            continue;
        }
        out.push(stripped.to_string());
    }
    Ok(out)
}

/// Classify a single SQL statement strictly via `morzedb_sql::strip_leading_comments`
/// and `turso_parser::lexer::Lexer`.
///
/// Only strictly read-only queries (`SELECT`, `VALUES`, read-only `WITH ... SELECT/VALUES`
/// with no mutating CTE and no `RETURNING`) classify as [`SqlRoute::Query`].
/// `WITH ... INSERT/UPDATE/DELETE/REPLACE` and any `... RETURNING` statement
/// ALWAYS classify as [`SqlRoute::Exec`].
pub fn classify_sql(sql: &str) -> Result<SqlRoute, CliError> {
    let stripped = strip_leading_comments(sql).trim();
    if stripped.is_empty() {
        return Err(CliError::Sql("empty SQL statement".to_string()));
    }
    let tokens = lex_non_trivia(stripped)?;
    if tokens.is_empty() {
        return Err(CliError::Sql("empty SQL statement".to_string()));
    }
    Ok(classify_tokens(&tokens))
}

fn classify_tokens(tokens: &[Tok<'_>]) -> SqlRoute {
    let end = if tokens.last().is_some_and(|t| t.token_type == TokenType::TK_SEMI) {
        tokens.len().saturating_sub(1)
    } else {
        tokens.len()
    };
    let slice = &tokens[..end];
    if slice.iter().any(|t| t.token_type == TokenType::TK_SEMI) {
        return SqlRoute::Forbidden;
    }
    let mut idx = 0usize;
    while idx < slice.len() && slice[idx].token_type == TokenType::TK_LP {
        idx += 1;
    }
    let Some(first) = slice.get(idx) else {
        return SqlRoute::Forbidden;
    };

    if matches!(
        first.token_type,
        TokenType::TK_BEGIN
            | TokenType::TK_COMMIT
            | TokenType::TK_ROLLBACK
            | TokenType::TK_END
            | TokenType::TK_SAVEPOINT
            | TokenType::TK_RELEASE
    ) {
        return SqlRoute::TxControl;
    }

    if is_forbidden_tok(first) {
        return SqlRoute::Forbidden;
    }

    if first.token_type == TokenType::TK_PRAGMA {
        let rest = &slice[idx + 1..];
        if rest.iter().any(is_forbidden_tok) {
            return SqlRoute::Forbidden;
        }
        return if is_read_only_pragma(rest) {
            SqlRoute::Query
        } else {
            SqlRoute::Exec
        };
    }

    if first.token_type == TokenType::TK_EXPLAIN {
        let mut inner = idx + 1;
        if slice.get(inner).is_some_and(|t| t.eq_kw("QUERY"))
            && slice.get(inner + 1).is_some_and(|t| t.eq_kw("PLAN"))
        {
            inner += 2;
        }
        if inner >= slice.len() {
            return SqlRoute::Forbidden;
        }
        return classify_tokens(&slice[inner..]);
    }

    if is_ddl_token(first.token_type) || first.eq_kw("TRUNCATE") {
        if slice[idx + 1..].iter().any(is_forbidden_tok) {
            return SqlRoute::Forbidden;
        }
        return SqlRoute::Ddl;
    }

    if matches!(
        first.token_type,
        TokenType::TK_INSERT | TokenType::TK_UPDATE | TokenType::TK_DELETE | TokenType::TK_REPLACE
    ) {
        if slice[idx + 1..].iter().any(is_forbidden_tok) {
            return SqlRoute::Forbidden;
        }
        return SqlRoute::Exec;
    }

    if first.token_type == TokenType::TK_WITH {
        for tok in &slice[idx + 1..] {
            if is_forbidden_tok(tok) || tok.token_type == TokenType::TK_PRAGMA {
                return SqlRoute::Forbidden;
            }
            if is_ddl_token(tok.token_type) || tok.eq_kw("TRUNCATE") {
                return SqlRoute::Ddl;
            }
            if is_mutating_token(tok.token_type) {
                return SqlRoute::Exec;
            }
        }
        return SqlRoute::Query;
    }

    if matches!(first.token_type, TokenType::TK_SELECT | TokenType::TK_VALUES) {
        for tok in &slice[idx + 1..] {
            if is_forbidden_tok(tok) || tok.token_type == TokenType::TK_PRAGMA {
                return SqlRoute::Forbidden;
            }
            if is_ddl_token(tok.token_type) || tok.eq_kw("TRUNCATE") {
                return SqlRoute::Ddl;
            }
            if is_mutating_token(tok.token_type) {
                return SqlRoute::Exec;
            }
        }
        return SqlRoute::Query;
    }

    SqlRoute::Forbidden
}

/// Incremental multi-line SQL buffer for interactive `BufRead` REPL sessions.
///
/// Recognizes top-level `;` terminators while keeping `CREATE [TEMP] TRIGGER
/// ... BEGIN ... END` bodies intact across multiple lines.
#[derive(Debug, Default)]
pub struct StatementBuffer {
    buf: String,
}

impl StatementBuffer {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        strip_leading_comments(&self.buf).trim().is_empty()
    }

    pub fn clear(&mut self) {
        self.buf.clear();
    }

    /// Append a line and return any completed SQL statements.
    ///
    /// Incomplete statements (including unterminated trigger bodies) remain
    /// buffered until a closing top-level `;` arrives.
    pub fn push_line(&mut self, line: &str) -> Result<Vec<String>, CliError> {
        if !self.buf.is_empty() {
            self.buf.push('\n');
        }
        self.buf.push_str(line);

        let trimmed = strip_leading_comments(&self.buf).trim();
        if trimmed.is_empty() {
            self.buf.clear();
            return Ok(Vec::new());
        }

        let tokens = match lex_non_trivia(&self.buf) {
            Ok(t) => t,
            Err(_) => {
                // Keep buffering if the user is in the middle of a multi-line literal/comment.
                return Ok(Vec::new());
            }
        };

        let mut depth = 0usize;
        let mut stmt_kw_idx = 0usize;
        let mut saw_create = false;
        let mut saw_temp = false;
        let mut is_trigger = false;
        let mut begin_depth = 0usize;
        let mut case_depth = 0usize;
        let mut has_complete_semi = false;

        for tok in &tokens {
            if stmt_kw_idx == 0 {
                saw_create = tok.token_type == TokenType::TK_CREATE;
                saw_temp = false;
                is_trigger = false;
            } else if saw_create && stmt_kw_idx == 1 {
                if tok.eq_kw("TEMP") || tok.eq_kw("TEMPORARY") {
                    saw_temp = true;
                } else if tok.token_type == TokenType::TK_TRIGGER {
                    is_trigger = true;
                }
            } else if saw_create && saw_temp && stmt_kw_idx == 2 {
                if tok.token_type == TokenType::TK_TRIGGER {
                    is_trigger = true;
                }
            }
            stmt_kw_idx += 1;

            if is_trigger && depth == 0 {
                if tok.token_type == TokenType::TK_BEGIN {
                    begin_depth += 1;
                } else if begin_depth > 0 {
                    if tok.eq_kw("CASE") {
                        case_depth += 1;
                    } else if tok.token_type == TokenType::TK_END {
                        if case_depth > 0 {
                            case_depth -= 1;
                        } else {
                            begin_depth -= 1;
                        }
                    }
                }
            }

            match tok.token_type {
                TokenType::TK_LP => depth += 1,
                TokenType::TK_RP => depth = depth.saturating_sub(1),
                TokenType::TK_SEMI if depth == 0 && begin_depth == 0 => {
                    has_complete_semi = true;
                    stmt_kw_idx = 0;
                    saw_create = false;
                    saw_temp = false;
                    is_trigger = false;
                    begin_depth = 0;
                    case_depth = 0;
                }
                _ => {}
            }
        }

        if !has_complete_semi {
            return Ok(Vec::new());
        }

        // Check whether trailing tokens exist after the final complete semicolon.
        let (complete_part, remainder) = split_at_last_complete_semi(&self.buf)?;
        let stmts = split_sql_statements(&complete_part)?;
        self.buf = remainder;
        Ok(stmts)
    }

    /// Flush any remaining buffered text at EOF.
    pub fn finish(&mut self) -> Result<Vec<String>, CliError> {
        let raw = std::mem::take(&mut self.buf);
        let stripped = strip_leading_comments(&raw).trim();
        if stripped.is_empty() {
            return Ok(Vec::new());
        }
        split_sql_statements(&raw)
    }
}

fn split_at_last_complete_semi(input: &str) -> Result<(String, String), CliError> {
    let mut lexer = Lexer::new(input.as_bytes());
    let mut offset = 0usize;
    let mut depth = 0usize;
    let mut stmt_kw_idx = 0usize;
    let mut saw_create = false;
    let mut saw_temp = false;
    let mut is_trigger = false;
    let mut begin_depth = 0usize;
    let mut case_depth = 0usize;
    let mut last_semi_end = None;

    while let Some(res) = lexer.next() {
        let tok = res.map_err(|e| CliError::Sql(format!("SQL lex error: {e}")))?;
        let start = offset;
        let end = start + tok.value.len();
        offset = end;
        if tok.token_type == TokenType::TK_NONE || tok.token_type == TokenType::TK_EOF {
            continue;
        }
        let text = &input[start..end];
        if stmt_kw_idx == 0 {
            saw_create = tok.token_type == TokenType::TK_CREATE;
            saw_temp = false;
            is_trigger = false;
        } else if saw_create && stmt_kw_idx == 1 {
            if text.eq_ignore_ascii_case("TEMP") || text.eq_ignore_ascii_case("TEMPORARY") {
                saw_temp = true;
            } else if tok.token_type == TokenType::TK_TRIGGER {
                is_trigger = true;
            }
        } else if saw_create && saw_temp && stmt_kw_idx == 2 {
            if tok.token_type == TokenType::TK_TRIGGER {
                is_trigger = true;
            }
        }
        stmt_kw_idx += 1;

        if is_trigger && depth == 0 {
            if tok.token_type == TokenType::TK_BEGIN {
                begin_depth += 1;
            } else if begin_depth > 0 {
                if text.eq_ignore_ascii_case("CASE") {
                    case_depth += 1;
                } else if tok.token_type == TokenType::TK_END {
                    if case_depth > 0 {
                        case_depth -= 1;
                    } else {
                        begin_depth -= 1;
                    }
                }
            }
        }

        match tok.token_type {
            TokenType::TK_LP => depth += 1,
            TokenType::TK_RP => depth = depth.saturating_sub(1),
            TokenType::TK_SEMI if depth == 0 && begin_depth == 0 => {
                last_semi_end = Some(end);
                stmt_kw_idx = 0;
                saw_create = false;
                saw_temp = false;
                is_trigger = false;
                begin_depth = 0;
                case_depth = 0;
            }
            _ => {}
        }
    }

    match last_semi_end {
        Some(pos) => Ok((input[..pos].to_string(), input[pos..].to_string())),
        None => Ok((String::new(), input.to_string())),
    }
}
