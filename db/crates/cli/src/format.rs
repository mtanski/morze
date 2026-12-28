//! Formatting helpers for `table`, `json`, and `csv` CLI output modes.

use clap::ValueEnum;
use morzedb_proto::SqlValue;
use serde_json::{json, Map, Value as JsonValue};

/// Supported output formats for `morzedb-cli`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
pub enum OutputFormat {
    #[default]
    Table,
    Json,
    Csv,
}

impl std::str::FromStr for OutputFormat {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "table" => Ok(Self::Table),
            "json" => Ok(Self::Json),
            "csv" => Ok(Self::Csv),
            other => Err(format!(
                "invalid format '{other}': expected table, json, or csv"
            )),
        }
    }
}

/// Format a single [`SqlValue`] for human-readable table or CSV output.
pub fn format_sql_value(val: &SqlValue) -> String {
    match val {
        SqlValue::Null => "NULL".to_string(),
        SqlValue::Int(i) => i.to_string(),
        SqlValue::Real(f) => f.to_string(),
        SqlValue::Text(s) => s.clone(),
        SqlValue::Blob(bytes) => {
            let mut out = String::with_capacity(2 + bytes.len() * 2);
            out.push_str("0x");
            for b in bytes {
                use std::fmt::Write;
                let _ = write!(&mut out, "{b:02x}");
            }
            out
        }
    }
}

fn sql_value_to_json(val: &SqlValue) -> JsonValue {
    match val {
        SqlValue::Null => JsonValue::Null,
        SqlValue::Int(i) => json!(*i),
        SqlValue::Real(f) => serde_json::Number::from_f64(*f)
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
        SqlValue::Text(s) => JsonValue::String(s.clone()),
        SqlValue::Blob(bytes) => JsonValue::String(format_sql_value(&SqlValue::Blob(bytes.clone()))),
    }
}

fn csv_escape(field: &str) -> String {
    if field.contains([',', '"', '\n', '\r']) {
        let mut out = String::with_capacity(field.len() + 2);
        out.push('"');
        for ch in field.chars() {
            if ch == '"' {
                out.push('"');
            }
            out.push(ch);
        }
        out.push('"');
        out
    } else {
        field.to_string()
    }
}

/// Format a query result set (`columns` + `rows`) in the requested format.
pub fn format_query_result(
    columns: &[String],
    rows: &[Vec<SqlValue>],
    fmt: OutputFormat,
) -> Result<String, String> {
    match fmt {
        OutputFormat::Table => Ok(format_table(columns, rows)),
        OutputFormat::Json => {
            let mut out_rows = Vec::with_capacity(rows.len());
            for row in rows {
                let mut obj = Map::with_capacity(columns.len());
                for (idx, col) in columns.iter().enumerate() {
                    let val = row.get(idx).unwrap_or(&SqlValue::Null);
                    obj.insert(col.clone(), sql_value_to_json(val));
                }
                out_rows.push(JsonValue::Object(obj));
            }
            serde_json::to_string_pretty(&out_rows)
                .map_err(|e| format!("failed to serialize JSON result: {e}"))
        }
        OutputFormat::Csv => {
            let mut out = String::new();
            let header: Vec<String> = columns.iter().map(|c| csv_escape(c)).collect();
            out.push_str(&header.join(","));
            out.push('\n');
            for row in rows {
                let cells: Vec<String> = (0..columns.len())
                    .map(|idx| {
                        let val = row.get(idx).unwrap_or(&SqlValue::Null);
                        match val {
                            SqlValue::Null => String::new(),
                            other => csv_escape(&format_sql_value(other)),
                        }
                    })
                    .collect();
                out.push_str(&cells.join(","));
                out.push('\n');
            }
            Ok(out)
        }
    }
}

/// Format a write/exec summary in the requested format.
pub fn format_exec_result(
    rows_affected: u64,
    last_insert_rowid: i64,
    fmt: OutputFormat,
) -> Result<String, String> {
    match fmt {
        OutputFormat::Table => Ok(format!(
            "OK ({rows_affected} row(s) affected, last_insert_rowid={last_insert_rowid})\n"
        )),
        OutputFormat::Json => serde_json::to_string_pretty(&json!({
            "rows_affected": rows_affected,
            "last_insert_rowid": last_insert_rowid,
        }))
        .map_err(|e| format!("failed to serialize JSON exec result: {e}")),
        OutputFormat::Csv => Ok(format!(
            "rows_affected,last_insert_rowid\n{rows_affected},{last_insert_rowid}\n"
        )),
    }
}

fn format_table(columns: &[String], rows: &[Vec<SqlValue>]) -> String {
    if columns.is_empty() {
        return format!("({} row(s))\n", rows.len());
    }
    let mut widths: Vec<usize> = columns.iter().map(|c| c.len()).collect();
    let mut rendered_rows: Vec<Vec<String>> = Vec::with_capacity(rows.len());
    for row in rows {
        let mut cells = Vec::with_capacity(columns.len());
        for (idx, w) in widths.iter_mut().enumerate() {
            let text = row
                .get(idx)
                .map(format_sql_value)
                .unwrap_or_else(|| "NULL".to_string());
            if text.len() > *w {
                *w = text.len();
            }
            cells.push(text);
        }
        rendered_rows.push(cells);
    }

    let mut out = String::new();
    for (idx, col) in columns.iter().enumerate() {
        if idx > 0 {
            out.push_str(" | ");
        }
        out.push_str(col);
        for _ in col.len()..widths[idx] {
            out.push(' ');
        }
    }
    out.push('\n');

    for (idx, w) in widths.iter().enumerate() {
        if idx > 0 {
            out.push_str("-+-");
        }
        for _ in 0..*w {
            out.push('-');
        }
    }
    out.push('\n');

    for cells in &rendered_rows {
        for (idx, cell) in cells.iter().enumerate() {
            if idx > 0 {
                out.push_str(" | ");
            }
            out.push_str(cell);
            for _ in cell.len()..widths[idx] {
                out.push(' ');
            }
        }
        out.push('\n');
    }
    out.push_str(&format!("({} row(s))\n", rows.len()));
    out
}
