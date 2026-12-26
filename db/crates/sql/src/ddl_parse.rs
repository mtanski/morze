//! Tokenization, identifier unescaping, and PK spec helpers for extended SQL DDL.

use turso_parser::lexer::Lexer;
use turso_parser::parser::Parser;
use turso_parser::token::TokenType;

use crate::SqlError;

#[derive(Debug, Clone)]
pub(super) struct SpannedToken<'a> {
    pub(super) start: usize,
    pub(super) end: usize,
    pub(super) text: &'a str,
    pub(super) token_type: TokenType,
}

impl<'a> SpannedToken<'a> {
    pub(super) fn eq_kw(&self, kw: &str) -> bool {
        self.text.eq_ignore_ascii_case(kw)
    }
}

pub(super) fn tokenize(input: &str) -> Result<Vec<SpannedToken<'_>>, SqlError> {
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

pub(super) fn split_statements(input: &str) -> Result<Vec<&str>, SqlError> {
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

fn unquote_ident(text: &str) -> Result<String, SqlError> {
    let bytes = text.as_bytes();
    if bytes.is_empty() {
        return Err(SqlError::Parse("empty identifier".to_string()));
    }
    let first = bytes[0];
    let last = bytes[bytes.len() - 1];
    match first {
        b'"' | b'`' => {
            if bytes.len() < 2 || last != first {
                return Err(SqlError::Parse(format!(
                    "mismatched quote delimiter in identifier '{text}'"
                )));
            }
            let q = first as char;
            let inner = &text[1..text.len() - 1];
            let mut chars = inner.chars().peekable();
            let mut out = String::with_capacity(inner.len());
            while let Some(c) = chars.next() {
                if c == q {
                    if chars.peek() == Some(&q) {
                        let _ = chars.next();
                        out.push(q);
                    } else {
                        return Err(SqlError::Parse(format!(
                            "unescaped quote delimiter in identifier '{text}'"
                        )));
                    }
                } else {
                    out.push(c);
                }
            }
            Ok(out)
        }
        b'[' => {
            if bytes.len() < 2 || last != b']' {
                return Err(SqlError::Parse(format!(
                    "mismatched bracket delimiter in identifier '{text}'"
                )));
            }
            Ok(text[1..text.len() - 1].to_string())
        }
        _ => {
            if matches!(last, b'"' | b'`' | b']') {
                return Err(SqlError::Parse(format!(
                    "mismatched quote delimiter in identifier '{text}'"
                )));
            }
            Ok(text.to_string())
        }
    }
}

pub(super) fn parse_ident(
    raw: &str,
    tokens: &[SpannedToken<'_>],
    idx: &mut usize,
) -> Result<String, SqlError> {
    let tok = tokens
        .get(*idx)
        .ok_or_else(|| SqlError::Parse("expected identifier".to_string()))?;
    if tok.token_type == TokenType::TK_LBRACKET {
        let open_end = tok.end;
        let mut cur = *idx + 1;
        while let Some(t) = tokens.get(cur) {
            if t.token_type == TokenType::TK_RBRACKET {
                let inner = &raw[open_end..t.start];
                if inner.is_empty() {
                    return Err(SqlError::Parse("empty bracketed identifier".to_string()));
                }
                *idx = cur + 1;
                return Ok(inner.to_string());
            }
            if t.token_type == TokenType::TK_LBRACKET {
                return Err(SqlError::Parse(
                    "nested '[' in bracketed identifier".to_string(),
                ));
            }
            cur += 1;
        }
        return Err(SqlError::Parse(
            "unterminated '[' in bracketed identifier".to_string(),
        ));
    }
    if tok.token_type == TokenType::TK_RBRACKET {
        return Err(SqlError::Parse(
            "unexpected ']' while parsing identifier".to_string(),
        ));
    }
    let name = unquote_ident(tok.text)?;
    *idx += 1;
    Ok(name)
}

pub(super) fn parse_qualified_name(
    raw: &str,
    tokens: &[SpannedToken<'_>],
    idx: &mut usize,
) -> Result<String, SqlError> {
    let first = parse_ident(raw, tokens, idx)?;
    if tokens.get(*idx).map(|t| t.token_type) == Some(TokenType::TK_DOT) {
        *idx += 1;
        parse_ident(raw, tokens, idx)
    } else {
        Ok(first)
    }
}

pub(super) fn parse_table_pk_prefix(
    raw: &str,
    item: &[SpannedToken<'_>],
) -> Result<Option<(String, usize)>, SqlError> {
    if item.len() >= 3
        && item[0].eq_kw("PRIMARY")
        && item[1].eq_kw("KEY")
        && item[2].token_type == TokenType::TK_LP
    {
        return Ok(Some((String::new(), 2)));
    }
    if item.first().is_some_and(|t| t.eq_kw("CONSTRAINT")) {
        let mut idx = 1usize;
        if parse_ident(raw, item, &mut idx).is_ok()
            && item.get(idx).is_some_and(|t| t.eq_kw("PRIMARY"))
            && item.get(idx + 1).is_some_and(|t| t.eq_kw("KEY"))
            && item.get(idx + 2).map(|t| t.token_type) == Some(TokenType::TK_LP)
        {
            let prefix = format!("{} ", raw[item[0].start..item[idx - 1].end].trim());
            return Ok(Some((prefix, idx + 2)));
        }
    }
    Ok(None)
}

pub(super) fn parse_pk_spec(
    raw: &str,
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
                return Err(SqlError::Parse(
                    "empty column entry in partition key list".to_string(),
                ));
            }
            let (col, is_desc, rendered) = parse_pk_col_spec(raw, part_item)?;
            if is_desc {
                return Err(SqlError::Parse(
                    "DESC ordering is not supported inside partition key list".to_string(),
                ));
            }
            partition_cols.push(col);
            flat_cols.push(rendered);
        }
        if partition_cols.is_empty() {
            return Err(SqlError::Parse(
                "empty partition column list in PRIMARY KEY ((...), ...)".to_string(),
            ));
        }

        let rest = &inner[part_close + 1..];
        if !rest.is_empty() {
            if rest[0].token_type != TokenType::TK_COMMA {
                return Err(SqlError::Parse(format!(
                    "expected ',' after partition key list, got '{}'",
                    rest[0].text
                )));
            }
            if rest[1..].is_empty()
                || rest.last().is_some_and(|t| t.token_type == TokenType::TK_COMMA)
            {
                return Err(SqlError::Parse(
                    "trailing comma in PRIMARY KEY clustering key list".to_string(),
                ));
            }
            for clust_item in split_top_level_commas(&rest[1..]) {
                if clust_item.is_empty() {
                    return Err(SqlError::Parse(
                        "empty column entry in clustering key list".to_string(),
                    ));
                }
                let (col, is_desc, rendered) = parse_pk_col_spec(raw, clust_item)?;
                clustering_cols.push((col, is_desc));
                flat_cols.push(rendered);
            }
        }
    } else {
        let mut seen_desc = false;
        for item in split_top_level_commas(inner) {
            if item.is_empty() {
                continue;
            }
            let (col, is_desc, rendered) = parse_pk_col_spec(raw, item)?;
            if is_desc {
                seen_desc = true;
            }
            if seen_desc {
                clustering_cols.push((col, is_desc));
            } else {
                partition_cols.push(col);
            }
            flat_cols.push(rendered);
        }
    }

    let rewritten = format!("PRIMARY KEY ({})", flat_cols.join(", "));
    Ok((partition_cols, clustering_cols, rewritten))
}

fn parse_pk_col_spec(
    raw: &str,
    tokens: &[SpannedToken<'_>],
) -> Result<(String, bool, String), SqlError> {
    if tokens.is_empty() {
        return Err(SqlError::Parse("empty column in PRIMARY KEY".to_string()));
    }
    let mut idx = 0usize;
    let col_start = tokens[0].start;
    let col = parse_ident(raw, tokens, &mut idx)?;
    let col_end = tokens[idx - 1].end;
    let mut rendered = vec![raw[col_start..col_end].to_string()];
    let mut is_desc = false;
    while idx < tokens.len() {
        if tokens[idx].eq_kw("COLLATE") {
            let mut c_idx = idx + 1;
            if c_idx >= tokens.len() {
                return Err(SqlError::Parse(
                    "expected collation name after COLLATE in PRIMARY KEY".to_string(),
                ));
            }
            let coll_start = tokens[c_idx].start;
            let _ = parse_ident(raw, tokens, &mut c_idx)?;
            let coll_end = tokens[c_idx - 1].end;
            rendered.push(format!("COLLATE {}", &raw[coll_start..coll_end]));
            idx = c_idx;
        } else if tokens[idx].eq_kw("DESC") {
            is_desc = true;
            rendered.push("DESC".to_string());
            idx += 1;
        } else if tokens[idx].eq_kw("ASC") {
            is_desc = false;
            idx += 1;
        } else if tokens[idx].eq_kw("ON")
            && tokens.get(idx + 1).is_some_and(|t| t.eq_kw("CONFLICT"))
        {
            rendered.push(raw[tokens[idx].start..tokens.last().expect("non-empty").end].to_string());
            break;
        } else {
            return Err(SqlError::Parse(format!(
                "unexpected token '{}' in PRIMARY KEY column spec",
                tokens[idx].text
            )));
        }
    }
    Ok((col, is_desc, rendered.join(" ")))
}

pub(super) fn find_matching_rp(
    tokens: &[SpannedToken<'_>],
    open_idx: usize,
) -> Result<usize, SqlError> {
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

pub(super) fn split_top_level_commas<'a>(
    tokens: &'a [SpannedToken<'a>],
) -> Vec<&'a [SpannedToken<'a>]> {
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

pub(super) fn is_table_constraint_start(tok: &SpannedToken<'_>) -> bool {
    tok.eq_kw("CONSTRAINT")
        || tok.eq_kw("PRIMARY")
        || tok.eq_kw("UNIQUE")
        || tok.eq_kw("CHECK")
        || tok.eq_kw("FOREIGN")
}

pub(super) fn has_inline_primary_key(tokens: &[SpannedToken<'_>]) -> bool {
    tokens
        .windows(2)
        .any(|w| w[0].eq_kw("PRIMARY") && w[1].eq_kw("KEY"))
}

pub(super) fn extract_col_type(tokens: &[SpannedToken<'_>]) -> String {
    let mut parts = Vec::new();
    let mut depth = 0usize;
    for tok in tokens {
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

pub(super) fn validate_sqlite_sql(sql: &str) -> Result<(), SqlError> {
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
