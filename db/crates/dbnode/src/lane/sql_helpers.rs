//! Pure SQL inspection, quoting, parameter rendering, and checked chunk-ID helpers.

use morzedb_proto::SqlValue;

/// Zero-allocation ASCII case-insensitive substring check.
pub(super) fn contains_ascii_ci(haystack: &str, needle: &[u8]) -> bool {
    let h = haystack.as_bytes();
    if needle.is_empty() {
        return true;
    }
    if h.len() < needle.len() {
        return false;
    }
    h.windows(needle.len())
        .any(|w| w.eq_ignore_ascii_case(needle))
}

/// Returns true if `sql` contains a top-level SQLite transaction-control
/// statement (`BEGIN`, `COMMIT`, `ROLLBACK`, `END`), skipping leading
/// whitespace and SQL comments (`-- ...` and `/* ... */`).
pub(super) fn has_top_level_tx_control(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    let mut at_stmt_start = true;
    while i < bytes.len() {
        if at_stmt_start {
            // Skip whitespace and comments.
            while i < bytes.len() {
                let b = bytes[i];
                if b.is_ascii_whitespace() || b == b';' {
                    i += 1;
                } else if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
                    i += 2;
                    while i < bytes.len() && bytes[i] != b'\n' {
                        i += 1;
                    }
                } else if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    i += 2;
                    while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                        i += 1;
                    }
                    i = (i + 2).min(bytes.len());
                } else {
                    break;
                }
            }
            if i >= bytes.len() {
                break;
            }
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            if i > start {
                let kw = &bytes[start..i];
                if kw.eq_ignore_ascii_case(b"BEGIN")
                    || kw.eq_ignore_ascii_case(b"COMMIT")
                    || kw.eq_ignore_ascii_case(b"END")
                {
                    return true;
                }
                if kw.eq_ignore_ascii_case(b"ROLLBACK") {
                    // Reject all top-level ROLLBACK in Exec/Ddl.
                    return true;
                }
            }
            at_stmt_start = false;
            continue;
        }
        match bytes[i] {
            b'\'' | b'"' => {
                let q = bytes[i];
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == q {
                        if bytes.get(i + 1) == Some(&q) {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(bytes.len());
            }
            b';' => {
                i += 1;
                at_stmt_start = true;
            }
            _ => {
                i += 1;
            }
        }
    }
    false
}

/// Returns `true` if `sql` contains any mutating or non-read statement,
/// skipping SQL comments (`-- ...`, `/* ... */`), single-quoted literals
/// (`'...'` with `''`), and double-quoted identifiers (`"..."` with `""`).
///
/// Rejects top-level `INSERT`, `UPDATE`, `DELETE`, `CREATE`, `ALTER`, `DROP`,
/// `REPLACE`, `VACUUM`, `ATTACH`, `DETACH`, `REINDEX`, `BEGIN`, `COMMIT`,
/// `END`, `ROLLBACK`, `SAVEPOINT`, `RELEASE`, mutating `PRAGMA ... = ...`,
/// and `WITH ... INSERT/UPDATE/DELETE/REPLACE`. Unterminated block comments
/// fail closed (`true`).
pub(super) fn has_mutating_statement(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut i = 0usize;

    while i < bytes.len() {
        // Skip whitespace, empty statement separators, and comments.
        let mut saw_unterminated_comment = false;
        while i < bytes.len() {
            let b = bytes[i];
            if b.is_ascii_whitespace() || b == b';' {
                i += 1;
            } else if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            } else if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
                i += 2;
                let mut closed = false;
                while i + 1 < bytes.len() {
                    if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                        i += 2;
                        closed = true;
                        break;
                    }
                    i += 1;
                }
                if !closed {
                    saw_unterminated_comment = true;
                    break;
                }
            } else {
                break;
            }
        }
        if saw_unterminated_comment {
            return true;
        }
        if i >= bytes.len() {
            break;
        }

        // Read leading keyword token if present.
        let start = i;
        while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
            i += 1;
        }
        let kw = &bytes[start..i];
        let is_pragma = kw.eq_ignore_ascii_case(b"PRAGMA");
        let is_with = kw.eq_ignore_ascii_case(b"WITH");
        if is_mutating_leading_keyword(kw) {
            return true;
        }
        if is_pragma {
            // Allow only explicitly read-only PRAGMAs (SQLite accepts mutating
            // PRAGMAs with function-call syntax such as `PRAGMA user_version(7)`
            // or bare keywords such as `PRAGMA optimize`).
            while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            let name_start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let mut pragma_name = &bytes[name_start..i];
            // Support schema-qualified `PRAGMA main.table_info(...)`.
            if bytes.get(i) == Some(&b'.') {
                i += 1;
                let sub_start = i;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                pragma_name = &bytes[sub_start..i];
            }
            if !is_readonly_pragma(pragma_name) {
                return true;
            }
        }

        // Scan the rest of the current statement until ';' (or EOF).
        let mut paren_depth = 0usize;
        while i < bytes.len() {
            match bytes[i] {
                b'\'' | b'"' | b'`' => {
                    let q = bytes[i];
                    i += 1;
                    while i < bytes.len() {
                        if bytes[i] == q {
                            if bytes.get(i + 1) == Some(&q) {
                                i += 2;
                            } else {
                                i += 1;
                                break;
                            }
                        } else {
                            i += 1;
                        }
                    }
                }
                b'[' => {
                    i += 1;
                    while i < bytes.len() {
                        if bytes[i] == b']' {
                            i += 1;
                            break;
                        }
                        i += 1;
                    }
                }
                b'-' if bytes.get(i + 1) == Some(&b'-') => {
                    i += 2;
                    while i < bytes.len() && bytes[i] != b'\n' {
                        i += 1;
                    }
                }
                b'/' if bytes.get(i + 1) == Some(&b'*') => {
                    i += 2;
                    let mut closed = false;
                    while i + 1 < bytes.len() {
                        if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                            i += 2;
                            closed = true;
                            break;
                        }
                        i += 1;
                    }
                    if !closed {
                        return true;
                    }
                }
                b'(' => {
                    paren_depth += 1;
                    i += 1;
                }
                b')' => {
                    paren_depth = paren_depth.saturating_sub(1);
                    i += 1;
                }
                b'=' if is_pragma => {
                    return true;
                }
                b';' => {
                    i += 1;
                    break;
                }
                b if is_with && paren_depth == 0 && (b.is_ascii_alphanumeric() || b == b'_') => {
                    let t_start = i;
                    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_')
                    {
                        i += 1;
                    }
                    let tok = &bytes[t_start..i];
                    if tok.eq_ignore_ascii_case(b"INSERT")
                        || tok.eq_ignore_ascii_case(b"UPDATE")
                        || tok.eq_ignore_ascii_case(b"DELETE")
                        || tok.eq_ignore_ascii_case(b"REPLACE")
                    {
                        return true;
                    }
                }
                _ => {
                    i += 1;
                }
            }
        }
    }
    false
}

fn is_readonly_pragma(name: &[u8]) -> bool {
    name.eq_ignore_ascii_case(b"table_info")
        || name.eq_ignore_ascii_case(b"table_xinfo")
        || name.eq_ignore_ascii_case(b"index_list")
        || name.eq_ignore_ascii_case(b"index_info")
        || name.eq_ignore_ascii_case(b"foreign_key_list")
        || name.eq_ignore_ascii_case(b"database_list")
        || name.eq_ignore_ascii_case(b"compile_options")
}

fn is_mutating_leading_keyword(kw: &[u8]) -> bool {
    kw.eq_ignore_ascii_case(b"INSERT")
        || kw.eq_ignore_ascii_case(b"UPDATE")
        || kw.eq_ignore_ascii_case(b"DELETE")
        || kw.eq_ignore_ascii_case(b"CREATE")
        || kw.eq_ignore_ascii_case(b"ALTER")
        || kw.eq_ignore_ascii_case(b"DROP")
        || kw.eq_ignore_ascii_case(b"REPLACE")
        || kw.eq_ignore_ascii_case(b"VACUUM")
        || kw.eq_ignore_ascii_case(b"ATTACH")
        || kw.eq_ignore_ascii_case(b"DETACH")
        || kw.eq_ignore_ascii_case(b"REINDEX")
        || kw.eq_ignore_ascii_case(b"BEGIN")
        || kw.eq_ignore_ascii_case(b"COMMIT")
        || kw.eq_ignore_ascii_case(b"END")
        || kw.eq_ignore_ascii_case(b"ROLLBACK")
        || kw.eq_ignore_ascii_case(b"SAVEPOINT")
        || kw.eq_ignore_ascii_case(b"RELEASE")
}

fn first_sql_keyword(sql: &str) -> Option<&str> {
    let mut s = sql;
    loop {
        s = s.trim_start();
        if let Some(rest) = s.strip_prefix("--") {
            match rest.find('\n') {
                Some(idx) => s = &rest[idx + 1..],
                None => return Some(""),
            }
        } else if let Some(rest) = s.strip_prefix("/*") {
            match rest.find("*/") {
                Some(idx) => s = &rest[idx + 2..],
                None => return None,
            }
        } else {
            break;
        }
    }
    Some(s.split_whitespace().next().unwrap_or(""))
}

fn is_tx_control(sql: &str) -> bool {
    let Some(kw) = first_sql_keyword(sql) else {
        return false;
    };
    kw.eq_ignore_ascii_case("BEGIN")
        || kw.eq_ignore_ascii_case("COMMIT")
        || kw.eq_ignore_ascii_case("ROLLBACK")
        || kw.eq_ignore_ascii_case("SAVEPOINT")
        || kw.eq_ignore_ascii_case("RELEASE")
}

/// Returns `true` if `sql` starts with a schema-mutating DDL keyword (`CREATE`, `ALTER`, or `DROP`),
/// skipping leading whitespace, `-- ...` line comments, and `/* ... */` block comments.
pub(super) fn is_schema_ddl(sql: &str) -> bool {
    let Some(kw) = first_sql_keyword(sql) else {
        return false;
    };
    kw.eq_ignore_ascii_case("CREATE")
        || kw.eq_ignore_ascii_case("ALTER")
        || kw.eq_ignore_ascii_case("DROP")
}

/// Returns `true` if `sql` starts with a DDL/schema-mutating or session-control keyword,
/// skipping leading whitespace, `-- ...` line comments, and `/* ... */` block comments.
/// Unterminated block comments return `true` conservatively so the statement cache invalidates.
pub(super) fn is_likely_ddl(sql: &str) -> bool {
    let Some(kw) = first_sql_keyword(sql) else {
        return true;
    };
    kw.eq_ignore_ascii_case("CREATE")
        || kw.eq_ignore_ascii_case("ALTER")
        || kw.eq_ignore_ascii_case("DROP")
        || kw.eq_ignore_ascii_case("VACUUM")
        || kw.eq_ignore_ascii_case("REINDEX")
        || kw.eq_ignore_ascii_case("ATTACH")
        || kw.eq_ignore_ascii_case("DETACH")
        || kw.eq_ignore_ascii_case("PRAGMA")
        || is_tx_control(sql)
}

/// Returns `true` when `sql` contains at most one statement (ignoring a trailing `;`).
pub(super) fn is_single_statement(sql: &str) -> bool {
    let trimmed = sql.trim();
    let without_trailing = trimmed.strip_suffix(';').unwrap_or(trimmed);
    !without_trailing.contains(';')
}

/// Checked manifest chunk ID encoder rejecting silent bit-mask truncation.
pub fn checked_shard_manifest_chunk_id(
    shard_id: u64,
    node_id: u64,
    manifest_gen: u64,
) -> Result<u128, String> {
    if shard_id > u32::MAX as u64 {
        return Err(format!("shard_id {shard_id} exceeds u32::MAX"));
    }
    if node_id > u32::MAX as u64 {
        return Err(format!("node_id {node_id} exceeds u32::MAX"));
    }
    if manifest_gen >= (1u64 << 56) {
        return Err(format!("manifest_gen {manifest_gen} exceeds 56-bit range"));
    }
    if manifest_gen == 0 {
        Ok(0x1000_0000_0000_0000_0000_0000_0000_0000u128 | (shard_id as u128))
    } else {
        Ok(0x1100_0000_0000_0000_0000_0000_0000_0000u128
            | ((shard_id as u128) << 88)
            | ((node_id as u128) << 56)
            | (manifest_gen as u128))
    }
}

/// Checked WAL frame chunk ID encoder rejecting silent bit-mask truncation.
pub fn checked_shard_wal_frame_chunk_id(
    shard_id: u64,
    node_id: u64,
    tx_seq: u64,
) -> Result<u128, String> {
    if shard_id > u32::MAX as u64 {
        return Err(format!("shard_id {shard_id} exceeds u32::MAX"));
    }
    if node_id > u32::MAX as u64 {
        return Err(format!("node_id {node_id} exceeds u32::MAX"));
    }
    if tx_seq >= (1u64 << 56) {
        return Err(format!("tx_seq {tx_seq} exceeds 56-bit range"));
    }
    Ok(0x3000_0000_0000_0000_0000_0000_0000_0000u128
        | ((shard_id as u128) << 88)
        | ((node_id as u128) << 56)
        | (tx_seq as u128))
}

/// Validate a SQLite savepoint identifier (`[A-Za-z_][A-Za-z0-9_]*`, max 64 chars).
pub fn validate_savepoint_name(name: &str) -> Result<&str, String> {
    if name.is_empty() || name.len() > 64 {
        return Err(format!("invalid savepoint name length: {}", name.len()));
    }
    let mut bytes = name.bytes();
    let first = bytes.next().unwrap();
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return Err(format!("invalid savepoint name: '{name}'"));
    }
    if !bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_') {
        return Err(format!("invalid savepoint name: '{name}'"));
    }
    Ok(name)
}

/// Safely double-quote a SQL identifier, escaping embedded double quotes.
pub fn quote_ident(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 2);
    out.push('"');
    for ch in name.chars() {
        if ch == '"' {
            out.push('"');
        }
        out.push(ch);
    }
    out.push('"');
    out
}

/// Render bound SQL parameters into a SQLite statement string (used for replay logs & tests).
///
/// Live SQL execution uses native `turso_core` parameter binding (`stmt.bind_at`).
pub fn render_sql_with_params(sql: &str, params: &[SqlValue]) -> String {
    if params.is_empty() {
        return sql.to_string();
    }
    let mut out = String::with_capacity(sql.len() + params.len() * 8);
    let mut p_idx = 0usize;
    let mut chars = sql.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\'' {
            out.push(ch);
            while let Some(c) = chars.next() {
                out.push(c);
                if c == '\'' {
                    if chars.peek() == Some(&'\'') {
                        out.push(chars.next().unwrap());
                    } else {
                        break;
                    }
                }
            }
            continue;
        }
        if ch == '"' {
            out.push(ch);
            while let Some(c) = chars.next() {
                out.push(c);
                if c == '"' {
                    if chars.peek() == Some(&'"') {
                        out.push(chars.next().unwrap());
                    } else {
                        break;
                    }
                }
            }
            continue;
        }
        if ch == '-' && chars.peek() == Some(&'-') {
            out.push(ch);
            out.push(chars.next().unwrap());
            for c in chars.by_ref() {
                out.push(c);
                if c == '\n' {
                    break;
                }
            }
            continue;
        }
        if ch == '/' && chars.peek() == Some(&'*') {
            out.push(ch);
            out.push(chars.next().unwrap());
            while let Some(c) = chars.next() {
                out.push(c);
                if c == '*' && chars.peek() == Some(&'/') {
                    out.push(chars.next().unwrap());
                    break;
                }
            }
            continue;
        }
        if ch == '?' {
            let mut digits = String::new();
            while let Some(&next) = chars.peek() {
                if next.is_ascii_digit() {
                    digits.push(chars.next().unwrap());
                } else {
                    break;
                }
            }
            if !digits.is_empty() {
                if let Ok(one_based) = digits.parse::<usize>() {
                    if one_based >= 1 && one_based - 1 < params.len() {
                        let idx = one_based - 1;
                        append_sql_literal(&mut out, &params[idx]);
                        if p_idx <= idx {
                            p_idx = idx + 1;
                        }
                        continue;
                    }
                }
                out.push('?');
                out.push_str(&digits);
            } else if p_idx < params.len() {
                append_sql_literal(&mut out, &params[p_idx]);
                p_idx += 1;
            } else {
                out.push('?');
            }
            continue;
        }
        out.push(ch);
    }
    out
}

pub(super) fn append_sql_literal(out: &mut String, val: &SqlValue) {
    match val {
        SqlValue::Null => out.push_str("NULL"),
        SqlValue::Int(i) => out.push_str(&i.to_string()),
        SqlValue::Real(f) => {
            if f.is_finite() {
                out.push_str(&f.to_string());
            } else {
                out.push_str("NULL");
            }
        }
        SqlValue::Text(s) => {
            out.push('\'');
            for ch in s.chars() {
                if ch == '\'' {
                    out.push('\'');
                }
                out.push(ch);
            }
            out.push('\'');
        }
        SqlValue::Blob(b) => {
            out.push_str("X'");
            for byte in b {
                use std::fmt::Write;
                let _ = write!(out, "{byte:02X}");
            }
            out.push('\'');
        }
    }
}
