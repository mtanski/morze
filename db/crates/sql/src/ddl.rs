//! Extended DDL parser AST types, entrypoints, and statement parsers over `turso_parser`.

#[path = "ddl_parse.rs"]
mod parse;

pub use parse::split_statements;

use turso_parser::token::TokenType;

use crate::catalog::ShardStrategy;
use crate::SqlError;
use parse::{
    extract_col_type, find_matching_rp, has_inline_primary_key, is_table_constraint_start,
    parse_ident, parse_pk_spec, parse_qualified_name, parse_table_pk_prefix,
    split_top_level_commas, validate_sqlite_sql, SpannedToken,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateTableGroupStmt {
    pub name: String,
    pub strategy: ShardStrategy,
}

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropTableStmt {
    pub name: String,
    pub if_exists: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TruncateTableStmt {
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SplitAtStmt {
    pub target: Option<String>,
    pub split_keys: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactShardStmt {
    pub shard_id: u64,
    pub rewrite_clamped: bool,
}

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

pub fn parse_statements(sql: &str) -> Result<Vec<MorzeStmt>, SqlError> {
    let mut out = Vec::new();
    for raw in parse::split_statements(sql)? {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let tokens = parse::tokenize(trimmed)?;
        if tokens.is_empty() {
            continue;
        }
        out.push(parse_one(trimmed, &tokens)?);
    }
    Ok(out)
}

fn parse_one(raw: &str, tokens: &[SpannedToken<'_>]) -> Result<MorzeStmt, SqlError> {
    if tokens.len() >= 3
        && tokens[0].eq_kw("CREATE")
        && tokens[1].eq_kw("TABLE")
        && tokens[2].eq_kw("GROUP")
    {
        return Ok(MorzeStmt::CreateTableGroup(parse_create_table_group(
            raw, tokens,
        )?));
    }

    if tokens[0].eq_kw("CREATE") && is_create_table(tokens) {
        return Ok(MorzeStmt::CreateTable(parse_create_table(raw, tokens)?));
    }

    if tokens.len() >= 2 && tokens[0].eq_kw("SPLIT") && tokens[1].eq_kw("AT") {
        return Ok(MorzeStmt::SplitAt(parse_split_at(raw, tokens, 2, None)?));
    }

    if tokens.len() >= 5
        && tokens[0].eq_kw("ALTER")
        && tokens[1].eq_kw("TABLE")
        && tokens[2].eq_kw("GROUP")
    {
        let mut idx = 3usize;
        let group = parse_ident(raw, tokens, &mut idx)?;
        if !tokens.get(idx).is_some_and(|t| t.eq_kw("SPLIT"))
            || !tokens.get(idx + 1).is_some_and(|t| t.eq_kw("AT"))
        {
            return Err(SqlError::Parse(
                "expected SPLIT AT after ALTER TABLE GROUP <name>".to_string(),
            ));
        }
        return Ok(MorzeStmt::SplitAt(parse_split_at(
            raw,
            tokens,
            idx + 2,
            Some(group),
        )?));
    }

    if tokens.len() >= 2 && tokens[0].eq_kw("DROP") && tokens[1].eq_kw("TABLE") {
        return Ok(MorzeStmt::DropTable(parse_drop_table(raw, tokens)?));
    }

    if tokens.len() >= 2 && tokens[0].eq_kw("TRUNCATE") && tokens[1].eq_kw("TABLE") {
        return Ok(MorzeStmt::TruncateTable(parse_truncate_table(raw, tokens)?));
    }

    if tokens.len() >= 2 && tokens[0].eq_kw("COMPACT") && tokens[1].eq_kw("SHARD") {
        return Ok(MorzeStmt::CompactShard(parse_compact_shard(tokens)?));
    }

    validate_sqlite_sql(raw)?;
    Ok(MorzeStmt::Sql(raw.to_string()))
}

fn is_create_table(tokens: &[SpannedToken<'_>]) -> bool {
    if tokens.len() < 2 {
        return false;
    }
    if tokens[1].eq_kw("TABLE") {
        return true;
    }
    tokens.len() >= 3
        && (tokens[1].eq_kw("TEMP") || tokens[1].eq_kw("TEMPORARY"))
        && tokens[2].eq_kw("TABLE")
}

fn parse_create_table_group(
    raw: &str,
    tokens: &[SpannedToken<'_>],
) -> Result<CreateTableGroupStmt, SqlError> {
    let mut idx = 3usize;
    let name = parse_ident(raw, tokens, &mut idx).map_err(|_| {
        SqlError::Parse("expected table group name in CREATE TABLE GROUP".to_string())
    })?;
    let mut strategy = ShardStrategy::Hash;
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
    let strat_tok = tokens.get(*idx + 2).ok_or_else(|| {
        SqlError::Parse("expected HASH, RANGE, or NONE after SHARD BY".to_string())
    })?;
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

fn parse_drop_table(raw: &str, tokens: &[SpannedToken<'_>]) -> Result<DropTableStmt, SqlError> {
    let mut idx = 2usize;
    let mut if_exists = false;
    if tokens.get(idx).is_some_and(|t| t.eq_kw("IF"))
        && tokens.get(idx + 1).is_some_and(|t| t.eq_kw("EXISTS"))
    {
        if_exists = true;
        idx += 2;
    }
    let name = parse_qualified_name(raw, tokens, &mut idx)?;
    if idx < tokens.len() {
        return Err(SqlError::Parse(format!(
            "unexpected token '{}' in DROP TABLE",
            tokens[idx].text
        )));
    }
    Ok(DropTableStmt { name, if_exists })
}

fn parse_truncate_table(
    raw: &str,
    tokens: &[SpannedToken<'_>],
) -> Result<TruncateTableStmt, SqlError> {
    let mut idx = 2usize;
    let name = parse_qualified_name(raw, tokens, &mut idx)?;
    if idx < tokens.len() {
        return Err(SqlError::Parse(format!(
            "unexpected token '{}' in TRUNCATE TABLE",
            tokens[idx].text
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
        return Err(SqlError::Parse("expected '(' after SPLIT AT".to_string()));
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
                    return Err(SqlError::Parse(
                        "empty key expression in SPLIT AT".to_string(),
                    ));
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
        return Err(SqlError::Parse(
            "empty key expression in SPLIT AT".to_string(),
        ));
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
            idx += 1;
            target = Some(parse_ident(raw, tokens, &mut idx)?);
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
        return Err(SqlError::Parse(
            "expected TABLE in CREATE TABLE".to_string(),
        ));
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

    let name = parse_qualified_name(raw, tokens, &mut idx)?;

    if tokens.get(idx).map(|t| t.token_type) != Some(TokenType::TK_LP) {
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
    }

    let close_rp = find_matching_rp(tokens, idx)?;
    let lp_byte = tokens[idx].start;

    let mut columns = Vec::new();
    let mut partition_cols = Vec::new();
    let mut clustering_cols = Vec::new();
    let mut body_parts = Vec::new();

    let inner_items = split_top_level_commas(&tokens[idx + 1..close_rp]);
    let mut saw_table_pk = false;
    let mut inline_pk_col: Option<String> = None;

    for item in inner_items {
        if item.is_empty() {
            continue;
        }
        if let Some((constraint_prefix, pk_lp)) = parse_table_pk_prefix(raw, item)? {
            saw_table_pk = true;
            let pk_close = find_matching_rp(item, pk_lp)?;
            let (pcols, ccols, rewritten_pk) = parse_pk_spec(raw, &item[pk_lp + 1..pk_close])?;
            partition_cols = pcols;
            clustering_cols = ccols;
            let tail_start = item[pk_close].end;
            let item_end = item.last().expect("non-empty").end;
            let tail = raw[tail_start..item_end].trim();
            if tail.is_empty() {
                body_parts.push(format!("{constraint_prefix}{rewritten_pk}"));
            } else {
                body_parts.push(format!("{constraint_prefix}{rewritten_pk} {tail}"));
            }
            continue;
        }

        let item_start = item[0].start;
        let item_end = item.last().expect("non-empty").end;
        let item_text = raw[item_start..item_end].trim().to_string();
        if !is_table_constraint_start(&item[0]) {
            let mut col_idx = 0usize;
            let col_name = parse_ident(raw, item, &mut col_idx)?;
            let col_type = extract_col_type(&item[col_idx..]);
            columns.push((col_name.clone(), col_type));
            if has_inline_primary_key(&item[col_idx..]) && inline_pk_col.is_none() {
                inline_pk_col = Some(col_name);
            }
        }
        body_parts.push(item_text);
    }

    let mut table_group = None;
    let mut interleave_parent = None;
    let mut shard_strategy = None;
    let mut sqlite_trailing_clauses = Vec::new();
    let mut t_idx = close_rp + 1;
    let mut trailing_pk_rewritten: Option<String> = None;
    let mut expect_table_option = false;

    while t_idx < tokens.len() {
        let tok = &tokens[t_idx];
        if expect_table_option {
            expect_table_option = false;
            if tok.eq_kw("WITHOUT") && tokens.get(t_idx + 1).is_some_and(|t| t.eq_kw("ROWID")) {
                sqlite_trailing_clauses.push("WITHOUT ROWID".to_string());
                t_idx += 2;
            } else if tok.eq_kw("STRICT") {
                sqlite_trailing_clauses.push("STRICT".to_string());
                t_idx += 1;
            } else {
                return Err(SqlError::Parse(format!(
                    "expected WITHOUT ROWID or STRICT after ',', got '{}'",
                    tok.text
                )));
            }
            if tokens.get(t_idx).map(|t| t.token_type) == Some(TokenType::TK_COMMA) {
                expect_table_option = true;
                t_idx += 1;
            }
            continue;
        }

        if tok.eq_kw("PRIMARY") && tokens.get(t_idx + 1).is_some_and(|t| t.eq_kw("KEY")) {
            let pk_lp = t_idx + 2;
            if tokens.get(pk_lp).map(|t| t.token_type) != Some(TokenType::TK_LP) {
                return Err(SqlError::Parse(
                    "expected '(' after PRIMARY KEY".to_string(),
                ));
            }
            let pk_rp = find_matching_rp(tokens, pk_lp)?;
            let (pcols, ccols, rewritten_pk) = parse_pk_spec(raw, &tokens[pk_lp + 1..pk_rp])?;
            partition_cols = pcols;
            clustering_cols = ccols;
            saw_table_pk = true;
            trailing_pk_rewritten = Some(rewritten_pk);
            t_idx = pk_rp + 1;
        } else if tok.eq_kw("IN")
            && tokens.get(t_idx + 1).is_some_and(|t| t.eq_kw("TABLE"))
            && tokens.get(t_idx + 2).is_some_and(|t| t.eq_kw("GROUP"))
        {
            t_idx += 3;
            table_group = Some(parse_ident(raw, tokens, &mut t_idx).map_err(|_| {
                SqlError::Parse("expected table group name after IN TABLE GROUP".to_string())
            })?);
        } else if tok.eq_kw("INTERLEAVE")
            && tokens.get(t_idx + 1).is_some_and(|t| t.eq_kw("IN"))
            && tokens.get(t_idx + 2).is_some_and(|t| t.eq_kw("PARENT"))
        {
            t_idx += 3;
            interleave_parent =
                Some(parse_qualified_name(raw, tokens, &mut t_idx).map_err(|_| {
                    SqlError::Parse(
                        "expected parent table name after INTERLEAVE IN PARENT".to_string(),
                    )
                })?);
        } else if tok.eq_kw("SHARD") && tokens.get(t_idx + 1).is_some_and(|t| t.eq_kw("BY")) {
            shard_strategy = Some(parse_shard_by(tokens, &mut t_idx)?);
        } else if tok.eq_kw("WITHOUT") && tokens.get(t_idx + 1).is_some_and(|t| t.eq_kw("ROWID")) {
            if !sqlite_trailing_clauses.is_empty() {
                return Err(SqlError::Parse(
                    "expected ',' before WITHOUT ROWID".to_string(),
                ));
            }
            sqlite_trailing_clauses.push("WITHOUT ROWID".to_string());
            t_idx += 2;
            if tokens.get(t_idx).map(|t| t.token_type) == Some(TokenType::TK_COMMA) {
                expect_table_option = true;
                t_idx += 1;
            }
        } else if tok.eq_kw("STRICT") {
            if !sqlite_trailing_clauses.is_empty() {
                return Err(SqlError::Parse("expected ',' before STRICT".to_string()));
            }
            sqlite_trailing_clauses.push("STRICT".to_string());
            t_idx += 1;
            if tokens.get(t_idx).map(|t| t.token_type) == Some(TokenType::TK_COMMA) {
                expect_table_option = true;
                t_idx += 1;
            }
        } else {
            return Err(SqlError::Parse(format!(
                "unexpected trailing token '{}' in CREATE TABLE '{name}'",
                tok.text
            )));
        }
    }

    if expect_table_option {
        return Err(SqlError::Parse(
            "trailing ',' in CREATE TABLE options".to_string(),
        ));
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

#[cfg(test)]
mod tests {
    use super::parse::split_statements;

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
