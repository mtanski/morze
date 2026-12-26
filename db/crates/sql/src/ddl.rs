//! Extended DDL parser wrapper over `turso_parser`.
//!
//! Recognizes `morzedb` DDL extensions (`CREATE TABLE GROUP`, `PRIMARY KEY
//! ((part...), clust...)`, `IN TABLE GROUP`, `INTERLEAVE IN PARENT`, `SHARD
//! BY`, `SPLIT AT`, `TRUNCATE TABLE`, `COMPACT SHARD`) and passes standard
//! SQLite statements through after syntax validation.

use turso_parser::lexer::Lexer;
use turso_parser::parser::Parser;
use turso_parser::token::TokenType;

use crate::catalog::ShardStrategy;
use crate::SqlError;

/// Parsed `CREATE TABLE GROUP` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateTableGroupStmt {
    pub name: String,
    pub strategy: ShardStrategy,
}

/// Parsed `CREATE TABLE` statement with `morzedb` clauses extracted and
/// rewritten into standard SQLite DDL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateTableStmt {
    pub name: String,
    pub columns: Vec<(String, String)>,
    pub partition_cols: Vec<String>,
    pub clustering_cols: Vec<(String, bool)>,
    pub table_group: Option<String>,
    pub interleave_parent: Option<String>,
    pub shard_strategy: Option<ShardStrategy>,
    pub if_not_exists: bool,
    pub normalized_sqlite_ddl: String,
}

/// Parsed `DROP TABLE` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropTableStmt {
    pub name: String,
    pub if_exists: bool,
}

/// Parsed `TRUNCATE TABLE` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TruncateTableStmt {
    pub name: String,
}

/// Parsed `SPLIT AT` or `ALTER TABLE GROUP ... SPLIT AT` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SplitAtStmt {
    pub target: Option<String>,
    pub split_keys: Vec<String>,
}

/// Parsed `COMPACT SHARD` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactShardStmt {
    pub shard_id: u64,
    pub rewrite_clamped: bool,
}

/// Top-level statement returned by [`parse_statement`] and [`parse_statements`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MorzeStmt {
    CreateTableGroup(CreateTableGroupStmt),
    CreateTable(CreateTableStmt),
    DropTable(DropTableStmt),
    TruncateTable(TruncateTableStmt),
    SplitAt(SplitAtStmt),
    CompactShard(CompactShardStmt),
    Sql(String),
}

#[derive(Debug, Clone)]
struct SpannedToken<'a> {
    start: usize,
    end: usize,
    text: &'a str,
    token_type: TokenType,
}

impl<'a> SpannedToken<'a> {
    fn eq_kw(&self, kw: &str) -> bool {
        self.text.eq_ignore_ascii_case(kw)
    }

    fn unquoted(&self) -> String {
        self.text
            .trim_matches(|c| c == '"' || c == '`' || c == '[' || c == ']')
            .to_string()
    }
}

/// Parse a single SQL or `morzedb` DDL statement.
pub fn parse_statement(sql: &str) -> Result<MorzeStmt, SqlError> {
    let mut stmts = parse_statements(sql)?;
    match stmts.len() {
        0 => Err(SqlError::Parse("empty statement".to_string())),
        1 => Ok(stmts.pop().expect("len == 1")),
        n => Err(SqlError::Parse(format!(
            "expected a single statement, got {n}"
        ))),
    }
}

/// Parse one or more semicolon-separated SQL or `morzedb` DDL statements.
pub fn parse_statements(sql: &str) -> Result<Vec<MorzeStmt>, SqlError> {
    let mut out = Vec::new();
    for raw in split_statements(sql)? {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let tokens = tokenize(trimmed)?;
        if tokens.is_empty() {
            continue;
        }
        out.push(parse_one(trimmed, &tokens)?);
    }
    Ok(out)
}

fn tokenize(input: &str) -> Result<Vec<SpannedToken<'_>>, SqlError> {
    let mut lexer = Lexer::new(input.as_bytes());
    let mut offset = 0usize;
    let mut out = Vec::new();
    while let Some(res) = lexer.next() {
        let tok = res.map_err(|e| SqlError::Parse(e.to_string()))?;
        let start = offset;
        let len = tok.value.len();
        let end = start + len;
        offset = end;
        if tok.token_type == TokenType::TK_NONE {
            continue;
        }
        let text = &input[start..end];
        out.push(SpannedToken {
            start,
            end,
            text,
            token_type: tok.token_type,
        });
    }
    Ok(out)
}

fn split_statements(input: &str) -> Result<Vec<&str>, SqlError> {
    let tokens = tokenize(input)?;
    let mut stmts = Vec::new();
    let mut seg_start = 0usize;
    let mut depth = 0usize;
    let mut stmt_kw_idx = 0usize;
    let mut saw_create = false;
    let mut saw_temp = false;
    let mut is_trigger_stmt = false;
    let mut begin_depth = 0usize;
    let mut case_depth = 0usize;
    for tok in &tokens {
        if stmt_kw_idx == 0 {
            saw_create = tok.eq_kw("CREATE");
        } else if stmt_kw_idx == 1 && saw_create {
            if tok.eq_kw("TRIGGER") {
                is_trigger_stmt = true;
            } else if tok.eq_kw("TEMP") || tok.eq_kw("TEMPORARY") {
                saw_temp = true;
            }
        } else if stmt_kw_idx == 2 && saw_create && saw_temp && tok.eq_kw("TRIGGER") {
            is_trigger_stmt = true;
        }
        stmt_kw_idx += 1;

        if is_trigger_stmt && depth == 0 {
            if tok.eq_kw("BEGIN") {
                begin_depth += 1;
            } else if tok.eq_kw("CASE") {
                case_depth += 1;
            } else if tok.eq_kw("END") {
                if case_depth > 0 {
                    case_depth -= 1;
                } else {
                    begin_depth = begin_depth.saturating_sub(1);
                }
            }
        }

        match tok.token_type {
            TokenType::TK_LP => depth += 1,
            TokenType::TK_RP => depth = depth.saturating_sub(1),
            TokenType::TK_SEMI if depth == 0 && begin_depth == 0 => {
                stmts.push(&input[seg_start..tok.start]);
                seg_start = tok.end;
                stmt_kw_idx = 0;
                saw_create = false;
                saw_temp = false;
                is_trigger_stmt = false;
                begin_depth = 0;
                case_depth = 0;
            }
            _ => {}
        }
    }
    if seg_start < input.len() {
        stmts.push(&input[seg_start..]);
    }
    Ok(stmts)
}

fn parse_one(raw: &str, tokens: &[SpannedToken<'_>]) -> Result<MorzeStmt, SqlError> {
    // CREATE TABLE GROUP ...
    if tokens.len() >= 3
        && tokens[0].eq_kw("CREATE")
        && tokens[1].eq_kw("TABLE")
        && tokens[2].eq_kw("GROUP")
    {
        return Ok(MorzeStmt::CreateTableGroup(parse_create_table_group(
            tokens,
        )?));
    }

    // CREATE [TEMP|TEMPORARY] TABLE ...
    if tokens[0].eq_kw("CREATE") && is_create_table(tokens) {
        return Ok(MorzeStmt::CreateTable(parse_create_table(raw, tokens)?));
    }

    // SPLIT AT (...) [ON <target>]
    if tokens.len() >= 2 && tokens[0].eq_kw("SPLIT") && tokens[1].eq_kw("AT") {
        return Ok(MorzeStmt::SplitAt(parse_split_at(raw, tokens, 2, None)?));
    }

    // ALTER TABLE GROUP <g> SPLIT AT (...)
    if tokens.len() >= 5
        && tokens[0].eq_kw("ALTER")
        && tokens[1].eq_kw("TABLE")
        && tokens[2].eq_kw("GROUP")
    {
        let group = tokens[3].unquoted();
        if !tokens[4].eq_kw("SPLIT")
            || tokens.get(5).map(|t| t.eq_kw("AT")) != Some(true)
        {
            return Err(SqlError::Parse(
                "expected SPLIT AT after ALTER TABLE GROUP <name>".to_string(),
            ));
        }
        return Ok(MorzeStmt::SplitAt(parse_split_at(
            raw,
            tokens,
            6,
            Some(group),
        )?));
    }

    // DROP TABLE [IF EXISTS] <name>
    if tokens.len() >= 2 && tokens[0].eq_kw("DROP") && tokens[1].eq_kw("TABLE") {
        return Ok(MorzeStmt::DropTable(parse_drop_table(tokens)?));
    }

    // TRUNCATE TABLE <name>
    if tokens.len() >= 2 && tokens[0].eq_kw("TRUNCATE") && tokens[1].eq_kw("TABLE") {
        return Ok(MorzeStmt::TruncateTable(parse_truncate_table(tokens)?));
    }

    // COMPACT SHARD <shard_id> [REWRITE CLAMPED]
    if tokens.len() >= 2 && tokens[0].eq_kw("COMPACT") && tokens[1].eq_kw("SHARD") {
        return Ok(MorzeStmt::CompactShard(parse_compact_shard(tokens)?));
    }

    // Standard SQLite passthrough, validated by turso_parser.
    validate_sqlite_sql(raw)?;
    Ok(MorzeStmt::Sql(raw.to_string()))
}

fn is_create_table(tokens: &[SpannedToken<'_>]) -> bool {
    if tokens.len() < 3 {
        return false;
    }
    if tokens[1].eq_kw("TABLE") {
        return !tokens[2].eq_kw("GROUP");
    }
    (tokens[1].eq_kw("TEMP") || tokens[1].eq_kw("TEMPORARY")) && tokens[2].eq_kw("TABLE")
}

fn parse_create_table_group(tokens: &[SpannedToken<'_>]) -> Result<CreateTableGroupStmt, SqlError> {
    if tokens.len() < 4 {
        return Err(SqlError::Parse(
            "expected table group name in CREATE TABLE GROUP".to_string(),
        ));
    }
    let name = tokens[3].unquoted();
    let mut strategy = ShardStrategy::Hash;
    let mut idx = 4usize;
    if idx < tokens.len() {
        strategy = parse_shard_by(tokens, &mut idx)?;
    }
    if idx < tokens.len() {
        return Err(SqlError::Parse(format!(
            "unexpected token '{}' in CREATE TABLE GROUP",
            tokens[idx].text
        )));
    }
    Ok(CreateTableGroupStmt { name, strategy })
}

fn parse_shard_by(tokens: &[SpannedToken<'_>], idx: &mut usize) -> Result<ShardStrategy, SqlError> {
    if !tokens.get(*idx).is_some_and(|t| t.eq_kw("SHARD"))
        || !tokens.get(*idx + 1).is_some_and(|t| t.eq_kw("BY"))
    {
        return Err(SqlError::Parse(format!(
            "expected SHARD BY, got '{}'",
            tokens[*idx].text
        )));
    }
    let strat_tok = tokens
        .get(*idx + 2)
        .ok_or_else(|| SqlError::Parse("expected HASH, RANGE, or NONE after SHARD BY".to_string()))?;
    *idx += 3;
    if strat_tok.eq_kw("HASH") {
        Ok(ShardStrategy::Hash)
    } else if strat_tok.eq_kw("RANGE") {
        Ok(ShardStrategy::Range)
    } else if strat_tok.eq_kw("NONE") {
        Ok(ShardStrategy::None)
    } else {
        Err(SqlError::Parse(format!(
            "invalid SHARD BY strategy '{}'; expected HASH, RANGE, or NONE",
            strat_tok.text
        )))
    }
}

fn parse_drop_table(tokens: &[SpannedToken<'_>]) -> Result<DropTableStmt, SqlError> {
    let mut idx = 2usize;
    let mut if_exists = false;
    if tokens.get(idx).is_some_and(|t| t.eq_kw("IF"))
        && tokens.get(idx + 1).is_some_and(|t| t.eq_kw("EXISTS"))
    {
        if_exists = true;
        idx += 2;
    }
    let name_tok = tokens
        .get(idx)
        .ok_or_else(|| SqlError::Parse("expected table name in DROP TABLE".to_string()))?;
    let name = name_tok.unquoted();
    idx += 1;
    if idx < tokens.len() {
        return Err(SqlError::Parse(format!(
            "unexpected token '{}' in DROP TABLE",
            tokens[idx].text
        )));
    }
    Ok(DropTableStmt { name, if_exists })
}

fn parse_truncate_table(tokens: &[SpannedToken<'_>]) -> Result<TruncateTableStmt, SqlError> {
    let name_tok = tokens
        .get(2)
        .ok_or_else(|| SqlError::Parse("expected table name in TRUNCATE TABLE".to_string()))?;
    let name = name_tok.unquoted();
    if tokens.len() > 3 {
        return Err(SqlError::Parse(format!(
            "unexpected token '{}' in TRUNCATE TABLE",
            tokens[3].text
        )));
    }
    Ok(TruncateTableStmt { name })
}

fn parse_compact_shard(tokens: &[SpannedToken<'_>]) -> Result<CompactShardStmt, SqlError> {
    let id_tok = tokens
        .get(2)
        .ok_or_else(|| SqlError::Parse("expected shard id in COMPACT SHARD".to_string()))?;
    let shard_id = id_tok
        .text
        .parse::<u64>()
        .map_err(|_| SqlError::Parse(format!("invalid shard id '{}'", id_tok.text)))?;
    let mut idx = 3usize;
    let mut rewrite_clamped = false;
    if idx < tokens.len() {
        if tokens[idx].eq_kw("REWRITE")
            && tokens.get(idx + 1).is_some_and(|t| t.eq_kw("CLAMPED"))
        {
            rewrite_clamped = true;
            idx += 2;
        } else {
            return Err(SqlError::Parse(format!(
                "unexpected token '{}' in COMPACT SHARD",
                tokens[idx].text
            )));
        }
    }
    if idx < tokens.len() {
        return Err(SqlError::Parse(format!(
            "unexpected token '{}' in COMPACT SHARD",
            tokens[idx].text
        )));
    }
    Ok(CompactShardStmt {
        shard_id,
        rewrite_clamped,
    })
}

fn parse_split_at(
    raw: &str,
    tokens: &[SpannedToken<'_>],
    mut idx: usize,
    initial_target: Option<String>,
) -> Result<SplitAtStmt, SqlError> {
    if tokens.get(idx).map(|t| t.token_type) != Some(TokenType::TK_LP) {
        return Err(SqlError::Parse(
            "expected '(' after SPLIT AT".to_string(),
        ));
    }
    let close_idx = find_matching_rp(tokens, idx)?;
    let inner_tokens = &tokens[idx + 1..close_idx];
    if inner_tokens.is_empty() {
        return Err(SqlError::Parse(
            "SPLIT AT requires at least one key expression".to_string(),
        ));
    }

    let mut split_keys = Vec::new();
    let mut depth = 0usize;
    let mut expr_start = inner_tokens[0].start;
    let mut prev_end = inner_tokens[0].end;
    for tok in inner_tokens {
        match tok.token_type {
            TokenType::TK_LP => depth += 1,
            TokenType::TK_RP => depth = depth.saturating_sub(1),
            TokenType::TK_COMMA if depth == 0 => {
                let expr = raw[expr_start..prev_end].trim();
                if expr.is_empty() {
                    return Err(SqlError::Parse("empty key expression in SPLIT AT".to_string()));
                }
                split_keys.push(expr.to_string());
                expr_start = tok.end;
            }
            _ => {}
        }
        prev_end = tok.end;
    }
    let last = raw[expr_start..prev_end].trim();
    if last.is_empty() {
        return Err(SqlError::Parse("empty key expression in SPLIT AT".to_string()));
    }
    split_keys.push(last.to_string());

    idx = close_idx + 1;
    let mut target = initial_target;
    if idx < tokens.len() {
        if tokens[idx].eq_kw("ON") {
            if target.is_some() {
                return Err(SqlError::Parse(
                    "duplicate target in ALTER TABLE GROUP ... SPLIT AT ... ON".to_string(),
                ));
            }
            let t_tok = tokens
                .get(idx + 1)
                .ok_or_else(|| SqlError::Parse("expected target name after ON".to_string()))?;
            target = Some(t_tok.unquoted());
            idx += 2;
        } else {
            return Err(SqlError::Parse(format!(
                "unexpected token '{}' in SPLIT AT",
                tokens[idx].text
            )));
        }
    }
    if idx < tokens.len() {
        return Err(SqlError::Parse(format!(
            "unexpected token '{}' in SPLIT AT",
            tokens[idx].text
        )));
    }
    Ok(SplitAtStmt { target, split_keys })
}

fn parse_create_table(raw: &str, tokens: &[SpannedToken<'_>]) -> Result<CreateTableStmt, SqlError> {
    let mut idx = 1usize;
    if tokens[idx].eq_kw("TEMP") || tokens[idx].eq_kw("TEMPORARY") {
        idx += 1;
    }
    if !tokens.get(idx).is_some_and(|t| t.eq_kw("TABLE")) {
        return Err(SqlError::Parse("expected TABLE in CREATE TABLE".to_string()));
    }
    idx += 1;

    let mut if_not_exists = false;
    if tokens.get(idx).is_some_and(|t| t.eq_kw("IF"))
        && tokens.get(idx + 1).is_some_and(|t| t.eq_kw("NOT"))
        && tokens.get(idx + 2).is_some_and(|t| t.eq_kw("EXISTS"))
    {
        if_not_exists = true;
        idx += 3;
    }

    let name_tok = tokens
        .get(idx)
        .ok_or_else(|| SqlError::Parse("expected table name in CREATE TABLE".to_string()))?;
    let name = name_tok.unquoted();
    idx += 1;

    let open_lp = tokens
        .get(idx)
        .filter(|t| t.token_type == TokenType::TK_LP)
        .ok_or_else(|| {
            // Possibly CREATE TABLE ... AS SELECT ...; pass through directly.
            SqlError::Parse(format!(
                "expected '(' after table name '{name}'"
            ))
        });
    let Ok(_) = open_lp else {
        validate_sqlite_sql(raw)?;
        return Ok(CreateTableStmt {
            name,
            columns: Vec::new(),
            partition_cols: Vec::new(),
            clustering_cols: Vec::new(),
            table_group: None,
            interleave_parent: None,
            shard_strategy: None,
            if_not_exists,
            normalized_sqlite_ddl: raw.to_string(),
        });
    };

    let close_rp = find_matching_rp(tokens, idx)?;
    let lp_byte = tokens[idx].start;

    let mut columns = Vec::new();
    let mut partition_cols = Vec::new();
    let mut clustering_cols = Vec::new();
    let mut body_parts = Vec::new();

    // Parse comma-separated items inside CREATE TABLE (...).
    let inner_items = split_top_level_commas(&tokens[idx + 1..close_rp]);
    let mut saw_table_pk = false;
    let mut inline_pk_col: Option<String> = None;

    for item in inner_items {
        if item.is_empty() {
            continue;
        }
        // Check for table-level PRIMARY KEY (...) inside the table body.
        if item.len() >= 3
            && item[0].eq_kw("PRIMARY")
            && item[1].eq_kw("KEY")
            && item[2].token_type == TokenType::TK_LP
        {
            saw_table_pk = true;
            let pk_close = find_matching_rp(item, 2)?;
            let (pcols, ccols, rewritten_pk) = parse_pk_spec(&item[3..pk_close])?;
            partition_cols = pcols;
            clustering_cols = ccols;
            let tail_start = item[pk_close].end;
            let item_end = item.last().expect("non-empty").end;
            let tail = raw[tail_start..item_end].trim();
            if tail.is_empty() {
                body_parts.push(rewritten_pk);
            } else {
                body_parts.push(format!("{rewritten_pk} {tail}"));
            }
            continue;
        }

        // Regular column definition or other table constraint.
        let item_start = item[0].start;
        let item_end = item.last().expect("non-empty").end;
        let item_text = raw[item_start..item_end].trim().to_string();
        if !is_table_constraint_start(&item[0]) {
            let col_name = item[0].unquoted();
            let col_type = extract_col_type(item);
            columns.push((col_name.clone(), col_type));
            if has_inline_primary_key(item) && inline_pk_col.is_none() {
                inline_pk_col = Some(col_name);
            }
        }
        body_parts.push(item_text);
    }

    // Parse trailing clauses after closing ')'.
    let mut table_group = None;
    let mut interleave_parent = None;
    let mut shard_strategy = None;
    let mut sqlite_trailing_clauses = Vec::new();
    let mut t_idx = close_rp + 1;
    let mut trailing_pk_rewritten: Option<String> = None;

    while t_idx < tokens.len() {
        let tok = &tokens[t_idx];
        if tok.eq_kw("PRIMARY") && tokens.get(t_idx + 1).is_some_and(|t| t.eq_kw("KEY")) {
            let pk_lp = t_idx + 2;
            if tokens.get(pk_lp).map(|t| t.token_type) != Some(TokenType::TK_LP) {
                return Err(SqlError::Parse(
                    "expected '(' after PRIMARY KEY".to_string(),
                ));
            }
            let pk_rp = find_matching_rp(tokens, pk_lp)?;
            let (pcols, ccols, rewritten_pk) = parse_pk_spec(&tokens[pk_lp + 1..pk_rp])?;
            partition_cols = pcols;
            clustering_cols = ccols;
            saw_table_pk = true;
            trailing_pk_rewritten = Some(rewritten_pk);
            t_idx = pk_rp + 1;
        } else if tok.eq_kw("IN")
            && tokens.get(t_idx + 1).is_some_and(|t| t.eq_kw("TABLE"))
            && tokens.get(t_idx + 2).is_some_and(|t| t.eq_kw("GROUP"))
        {
            let g_tok = tokens.get(t_idx + 3).ok_or_else(|| {
                SqlError::Parse("expected table group name after IN TABLE GROUP".to_string())
            })?;
            table_group = Some(g_tok.unquoted());
            t_idx += 4;
        } else if tok.eq_kw("INTERLEAVE")
            && tokens.get(t_idx + 1).is_some_and(|t| t.eq_kw("IN"))
            && tokens.get(t_idx + 2).is_some_and(|t| t.eq_kw("PARENT"))
        {
            let p_tok = tokens.get(t_idx + 3).ok_or_else(|| {
                SqlError::Parse(
                    "expected parent table name after INTERLEAVE IN PARENT".to_string(),
                )
            })?;
            interleave_parent = Some(p_tok.unquoted());
            t_idx += 4;
        } else if tok.eq_kw("SHARD") && tokens.get(t_idx + 1).is_some_and(|t| t.eq_kw("BY")) {
            shard_strategy = Some(parse_shard_by(tokens, &mut t_idx)?);
        } else if tok.eq_kw("WITHOUT") && tokens.get(t_idx + 1).is_some_and(|t| t.eq_kw("ROWID")) {
            sqlite_trailing_clauses.push("WITHOUT ROWID".to_string());
            t_idx += 2;
        } else if tok.eq_kw("STRICT") {
            sqlite_trailing_clauses.push("STRICT".to_string());
            t_idx += 1;
        } else {
            return Err(SqlError::Parse(format!(
                "unexpected trailing token '{}' in CREATE TABLE '{name}'",
                tok.text
            )));
        }
    }

    if let Some(pk) = trailing_pk_rewritten {
        body_parts.push(pk);
    }

    if !saw_table_pk {
        if let Some(col) = inline_pk_col {
            partition_cols.push(col);
        }
    }

    let prefix = raw[..lp_byte].trim_end();
    let mut normalized = format!("{prefix} ({})", body_parts.join(", "));
    if !sqlite_trailing_clauses.is_empty() {
        normalized.push(' ');
        normalized.push_str(&sqlite_trailing_clauses.join(", "));
    }

    validate_sqlite_sql(&normalized)?;

    Ok(CreateTableStmt {
        name,
        columns,
        partition_cols,
        clustering_cols,
        table_group,
        interleave_parent,
        shard_strategy,
        if_not_exists,
        normalized_sqlite_ddl: normalized,
    })
}

/// Parse the token slice inside `PRIMARY KEY ( ... )`.
///
/// Recognizes both:
/// - `((p1, p2), c1 [ASC|DESC], c2 [ASC|DESC])`
/// - `(c1 [ASC|DESC], c2 [ASC|DESC])`
///
/// Returns `(partition_cols, clustering_cols, rewritten_sqlite_pk_clause)`.
fn parse_pk_spec(
    inner: &[SpannedToken<'_>],
) -> Result<(Vec<String>, Vec<(String, bool)>, String), SqlError> {
    if inner.is_empty() {
        return Err(SqlError::Parse("empty PRIMARY KEY column list".to_string()));
    }
    let mut partition_cols = Vec::new();
    let mut clustering_cols = Vec::new();
    let mut flat_cols = Vec::new();

    if inner[0].token_type == TokenType::TK_LP {
        let part_close = find_matching_rp(inner, 0)?;
        for part_item in split_top_level_commas(&inner[1..part_close]) {
            if part_item.is_empty() {
                continue;
            }
            let col = part_item[0].unquoted();
            partition_cols.push(col.clone());
            flat_cols.push(col);
        }
        if partition_cols.is_empty() {
            return Err(SqlError::Parse(
                "empty partition column list in PRIMARY KEY ((...), ...)".to_string(),
            ));
        }

        let rest = &inner[part_close + 1..];
        let mut rest_idx = 0usize;
        if rest_idx < rest.len() {
            if rest[rest_idx].token_type != TokenType::TK_COMMA {
                return Err(SqlError::Parse(format!(
                    "expected ',' after partition key list, got '{}'",
                    rest[rest_idx].text
                )));
            }
            rest_idx += 1;
            for clust_item in split_top_level_commas(&rest[rest_idx..]) {
                if clust_item.is_empty() {
                    continue;
                }
                let (col, is_desc) = parse_pk_col_order(clust_item)?;
                clustering_cols.push((col.clone(), is_desc));
                if is_desc {
                    flat_cols.push(format!("{col} DESC"));
                } else {
                    flat_cols.push(col);
                }
            }
        }
    } else {
        let mut seen_desc = false;
        for item in split_top_level_commas(inner) {
            if item.is_empty() {
                continue;
            }
            let (col, is_desc) = parse_pk_col_order(item)?;
            if is_desc {
                seen_desc = true;
            }
            if seen_desc {
                clustering_cols.push((col.clone(), is_desc));
            } else {
                partition_cols.push(col.clone());
            }
            if is_desc {
                flat_cols.push(format!("{col} DESC"));
            } else {
                flat_cols.push(col);
            }
        }
    }

    let rewritten = format!("PRIMARY KEY ({})", flat_cols.join(", "));
    Ok((partition_cols, clustering_cols, rewritten))
}

fn parse_pk_col_order(tokens: &[SpannedToken<'_>]) -> Result<(String, bool), SqlError> {
    let col = tokens[0].unquoted();
    let mut is_desc = false;
    for tok in &tokens[1..] {
        if tok.eq_kw("DESC") {
            is_desc = true;
        } else if tok.eq_kw("ASC") {
            is_desc = false;
        }
    }
    Ok((col, is_desc))
}

fn find_matching_rp(tokens: &[SpannedToken<'_>], open_idx: usize) -> Result<usize, SqlError> {
    let mut depth = 0usize;
    for (i, tok) in tokens.iter().enumerate().skip(open_idx) {
        match tok.token_type {
            TokenType::TK_LP => depth += 1,
            TokenType::TK_RP => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return Ok(i);
                }
            }
            _ => {}
        }
    }
    Err(SqlError::Parse("unmatched '('".to_string()))
}

fn split_top_level_commas<'a>(tokens: &'a [SpannedToken<'a>]) -> Vec<&'a [SpannedToken<'a>]> {
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut depth = 0usize;
    for (i, tok) in tokens.iter().enumerate() {
        match tok.token_type {
            TokenType::TK_LP => depth += 1,
            TokenType::TK_RP => depth = depth.saturating_sub(1),
            TokenType::TK_COMMA if depth == 0 => {
                out.push(&tokens[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    if start < tokens.len() {
        out.push(&tokens[start..]);
    }
    out
}

fn is_table_constraint_start(tok: &SpannedToken<'_>) -> bool {
    tok.eq_kw("CONSTRAINT")
        || tok.eq_kw("PRIMARY")
        || tok.eq_kw("UNIQUE")
        || tok.eq_kw("CHECK")
        || tok.eq_kw("FOREIGN")
}

fn has_inline_primary_key(tokens: &[SpannedToken<'_>]) -> bool {
    tokens
        .windows(2)
        .any(|w| w[0].eq_kw("PRIMARY") && w[1].eq_kw("KEY"))
}

fn extract_col_type(tokens: &[SpannedToken<'_>]) -> String {
    let mut parts = Vec::new();
    let mut depth = 0usize;
    for tok in tokens.iter().skip(1) {
        if depth == 0
            && (tok.eq_kw("PRIMARY")
                || tok.eq_kw("NOT")
                || tok.eq_kw("NULL")
                || tok.eq_kw("UNIQUE")
                || tok.eq_kw("CHECK")
                || tok.eq_kw("DEFAULT")
                || tok.eq_kw("COLLATE")
                || tok.eq_kw("REFERENCES")
                || tok.eq_kw("GENERATED")
                || tok.eq_kw("CONSTRAINT"))
        {
            break;
        }
        match tok.token_type {
            TokenType::TK_LP => depth += 1,
            TokenType::TK_RP => depth = depth.saturating_sub(1),
            _ => {}
        }
        parts.push(tok.text);
    }
    parts.join(" ")
}

fn validate_sqlite_sql(sql: &str) -> Result<(), SqlError> {
    let mut parser = Parser::new(sql.as_bytes());
    let mut parsed_any = false;
    while let Some(cmd) = parser
        .next_cmd()
        .map_err(|e| SqlError::Parse(e.to_string()))?
    {
        let _ = cmd;
        parsed_any = true;
    }
    if !parsed_any {
        return Err(SqlError::Parse("empty SQL statement".to_string()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_statements_preserves_create_trigger_body() {
        let sql = "\
            CREATE TABLE log (msg TEXT); \
            CREATE TRIGGER tr_ins AFTER INSERT ON items BEGIN \
                INSERT INTO log VALUES (CASE WHEN NEW.id > 0 THEN 'pos' ELSE 'neg' END); \
                INSERT INTO log VALUES ('done'); \
            END; \
            SELECT * FROM log;";
        let stmts = split_statements(sql).expect("split_statements");
        let non_empty: Vec<&str> = stmts
            .into_iter()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        assert_eq!(non_empty.len(), 3, "got statements: {non_empty:?}");
        assert!(non_empty[0].starts_with("CREATE TABLE log"));
        assert!(non_empty[1].starts_with("CREATE TRIGGER tr_ins"));
        assert!(non_empty[1].ends_with("END"));
        assert_eq!(non_empty[2], "SELECT * FROM log");
    }

    #[test]
    fn split_statements_preserves_temp_trigger_body() {
        let sql = "\
            CREATE TEMPORARY TRIGGER tr_del AFTER DELETE ON items BEGIN \
                INSERT INTO log VALUES ('a'); \
                INSERT INTO log VALUES ('b'); \
            END;";
        let stmts = split_statements(sql).expect("split_statements");
        let non_empty: Vec<&str> = stmts
            .into_iter()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        assert_eq!(non_empty.len(), 1, "got statements: {non_empty:?}");
        assert!(non_empty[0].ends_with("END"));
    }
}
