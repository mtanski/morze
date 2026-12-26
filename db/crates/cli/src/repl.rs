//! CLI argument parser, slash-command dispatcher, and interactive REPL.

use std::fs;
use std::io::{self, BufRead, IsTerminal, Write};
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Instant;

use morzedb_client::{ClientConfig, MorzeDb};
use rustyline::error::ReadlineError;
use rustyline::DefaultEditor;

use crate::backend::{format_result, CliBackend, ClusterBackend, LocalBackend, OutputMode};

const DEFAULT_LOCAL_DIR: &str = "morzedb-data";

/// Parsed command-line configuration for `morzedb-cli`.
#[derive(Debug, Clone)]
pub struct CliConfig {
    pub local_dir: Option<PathBuf>,
    pub anchor_addr: Option<String>,
    pub command: Option<String>,
    pub file: Option<PathBuf>,
    pub mode: OutputMode,
    pub timing: bool,
    pub show_help: bool,
}

impl Default for CliConfig {
    fn default() -> Self {
        Self {
            local_dir: None,
            anchor_addr: None,
            command: None,
            file: None,
            mode: OutputMode::Table,
            timing: false,
            show_help: false,
        }
    }
}

/// Alias kept for public callers referencing `CliArgs`.
pub type CliArgs = CliConfig;

/// Help text printed by `-h` / `--help`.
pub fn usage_text() -> &'static str {
    "\
morzedb-cli - interactive SQL and admin CLI for morzedb

USAGE:
    morzedb-cli [OPTIONS]

OPTIONS:
    --local <data_dir>       Run embedded local mode (default: ./morzedb-data)
    --anchor <cnode_addr>    Connect to a morzedb cluster anchor
    -c <sql>                 Execute SQL statement(s) and exit
    -f <file.sql>            Execute SQL statements from file and exit
    --mode table|json|csv    Output format mode (default: table)
    --timing                 Print execution time after each command
    -h, --help               Show this help message
"
}

/// Help text printed by `\help` inside the REPL.
pub fn repl_help_text() -> &'static str {
    "\
Slash commands:
  \\help                                  Show this help
  \\quit, \\q                              Exit morzedb-cli
  \\mode table|json|csv                   Change output format mode
  \\timing on|off                         Toggle elapsed time reporting
  \\groups                                List table groups, strategy, schema version
  \\tables                                List tables, group, placement, parent
  \\schema [group]                        Show canonical normalized DDL
  \\shards [group]                        Show shard IDs, bounds, SST counts
  \\explain route <group> <key>           Show target shard ID and hex routing key
  \\split <shard_id> <key>                Split a shard at the given key
  \\compact <shard_id> [--rewrite-clamped] Trigger compaction on a shard
  \\health                                 Show cluster node health
  \\outbox [shard_id]                      Show cross-shard outbox status
  \\fsck                                   Check shard bound contiguity and health

SQL statements end with a semicolon (;). Multi-line statements are supported."
}

/// Parse command-line arguments (excluding `argv[0]`).
pub fn parse_args<I, S>(args: I) -> Result<CliConfig, String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut cfg = CliConfig::default();
    let mut iter = args.into_iter().map(|s| s.as_ref().to_string());

    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--local" => {
                let val = iter
                    .next()
                    .ok_or_else(|| "missing value for --local".to_string())?;
                cfg.local_dir = Some(PathBuf::from(val));
            }
            "--anchor" => {
                let val = iter
                    .next()
                    .ok_or_else(|| "missing value for --anchor".to_string())?;
                cfg.anchor_addr = Some(val);
            }
            "-c" => {
                let val = iter
                    .next()
                    .ok_or_else(|| "missing value for -c".to_string())?;
                cfg.command = Some(val);
            }
            "-f" => {
                let val = iter
                    .next()
                    .ok_or_else(|| "missing value for -f".to_string())?;
                cfg.file = Some(PathBuf::from(val));
            }
            "--mode" => {
                let val = iter
                    .next()
                    .ok_or_else(|| "missing value for --mode".to_string())?;
                cfg.mode = OutputMode::from_str(&val)?;
            }
            "--timing" => {
                cfg.timing = true;
            }
            "-h" | "--help" => {
                cfg.show_help = true;
            }
            other => {
                return Err(format!("unknown flag: '{other}' (try --help)"));
            }
        }
    }

    if cfg.command.is_some() && cfg.file.is_some() {
        return Err("cannot specify both -c and -f".to_string());
    }
    if cfg.local_dir.is_some() && cfg.anchor_addr.is_some() {
        return Err("cannot specify both --local and --anchor".to_string());
    }
    Ok(cfg)
}

/// Top-level CLI entrypoint.
pub fn run_cli(cfg: CliConfig) -> Result<(), String> {
    if cfg.show_help {
        print!("{}", usage_text());
        return Ok(());
    }

    if let Some(addr_list) = cfg.anchor_addr {
        let anchors: Vec<String> = addr_list
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .collect();
        if anchors.is_empty() {
            return Err("invalid --anchor value: at least one address is required".to_string());
        }
        let db = MorzeDb::connect(ClientConfig {
            anchor_addrs: anchors.clone(),
            ..Default::default()
        })
        .map_err(|e| format!("failed to connect to cluster anchor(s) '{addr_list}': {e}"))?;
        let initial_route = db
            .list_shards(None)
            .ok()
            .and_then(|routes| {
                routes
                    .iter()
                    .find(|r| r.low_key.is_empty())
                    .cloned()
                    .or_else(|| routes.into_iter().next())
            });
        let active_group = initial_route
            .as_ref()
            .map(|r| r.group_id.to_string())
            .unwrap_or_else(|| "1".to_string());
        let active_key = initial_route
            .as_ref()
            .map(|r| r.low_key.clone())
            .unwrap_or_default();
        let mut backend =
            ClusterBackend::new(&db, anchors).with_active_route(&active_group, &active_key);

        if let Some(sql) = cfg.command {
            return exec_sql_and_print(&mut backend, &sql, cfg.mode, cfg.timing);
        }

        if let Some(file_path) = cfg.file {
            let content = fs::read_to_string(&file_path)
                .map_err(|e| format!("failed to read SQL file '{}': {e}", file_path.display()))?;
            return exec_sql_and_print(&mut backend, &content, cfg.mode, cfg.timing);
        }

        return run_repl(&mut backend, cfg.mode, cfg.timing, None);
    }

    let data_dir = cfg
        .local_dir
        .unwrap_or_else(|| PathBuf::from(DEFAULT_LOCAL_DIR));
    let mut backend = LocalBackend::open(&data_dir)?;
    let history_path = backend.history_path();

    if let Some(sql) = cfg.command {
        return exec_sql_and_print(&mut backend, &sql, cfg.mode, cfg.timing);
    }

    if let Some(file_path) = cfg.file {
        let content = fs::read_to_string(&file_path)
            .map_err(|e| format!("failed to read SQL file '{}': {e}", file_path.display()))?;
        return exec_sql_and_print(&mut backend, &content, cfg.mode, cfg.timing);
    }

    run_repl(&mut backend, cfg.mode, cfg.timing, Some(&history_path))
}

fn exec_sql_and_print(
    backend: &mut dyn CliBackend,
    sql: &str,
    mode: OutputMode,
    timing: bool,
) -> Result<(), String> {
    let start = Instant::now();
    let results = backend.execute_sql(sql)?;
    let elapsed = start.elapsed();
    for res in results {
        println!("{}", format_result(&res, mode));
    }
    if timing {
        println!("Time: {:.3} ms", elapsed.as_secs_f64() * 1000.0);
    }
    Ok(())
}

/// Run the interactive (or piped stdin) REPL loop.
pub fn run_repl(
    backend: &mut dyn CliBackend,
    mut mode: OutputMode,
    mut timing: bool,
    history_path: Option<&std::path::Path>,
) -> Result<(), String> {
    let mut sql_buf = String::new();

    if io::stdin().is_terminal() {
        let mut editor =
            DefaultEditor::new().map_err(|e| format!("failed to initialize line editor: {e}"))?;
        if let Some(path) = history_path {
            let _ = editor.load_history(path);
        }

        loop {
            let prompt = if sql_buf.trim().is_empty() {
                "morzedb> "
            } else {
                "     ... "
            };
            match editor.readline(prompt) {
                Ok(line) => {
                    let _ = editor.add_history_entry(&line);
                    match handle_repl_line(backend, &mut sql_buf, &line, &mut mode, &mut timing) {
                        LineOutcome::Continue => {}
                        LineOutcome::Quit => break,
                        LineOutcome::Error(msg) => {
                            let _ = writeln!(io::stderr(), "error: {msg}");
                        }
                    }
                }
                Err(ReadlineError::Interrupted) => {
                    sql_buf.clear();
                }
                Err(ReadlineError::Eof) => break,
                Err(e) => return Err(format!("readline error: {e}")),
            }
        }

        if let Some(path) = history_path {
            let _ = editor.save_history(path);
        }
    } else {
        let stdin = io::stdin();
        let mut had_error = false;
        for line_res in stdin.lock().lines() {
            let line = line_res.map_err(|e| format!("failed reading stdin: {e}"))?;
            match handle_repl_line(backend, &mut sql_buf, &line, &mut mode, &mut timing) {
                LineOutcome::Continue => {}
                LineOutcome::Quit => break,
                LineOutcome::Error(msg) => {
                    had_error = true;
                    let _ = writeln!(io::stderr(), "error: {msg}");
                }
            }
        }
        if !sql_buf.trim().is_empty() {
            let stmt = std::mem::take(&mut sql_buf);
            if let Err(msg) = exec_sql_and_print(backend, &stmt, mode, timing) {
                return Err(msg);
            }
        }
        if had_error {
            return Err("one or more statements failed".to_string());
        }
        return Ok(());
    }

    if !sql_buf.trim().is_empty() {
        if let Err(msg) = exec_sql_and_print(backend, &sql_buf, mode, timing) {
            return Err(msg);
        }
    }
    Ok(())
}

enum LineOutcome {
    Continue,
    Quit,
    Error(String),
}

fn handle_repl_line(
    backend: &mut dyn CliBackend,
    sql_buf: &mut String,
    line: &str,
    mode: &mut OutputMode,
    timing: &mut bool,
) -> LineOutcome {
    let trimmed = line.trim();
    if sql_buf.trim().is_empty() {
        if trimmed.is_empty() {
            return LineOutcome::Continue;
        }
        if trimmed.starts_with('\\') {
            return handle_slash_command(backend, trimmed, mode, timing);
        }
    }

    if !sql_buf.is_empty() {
        sql_buf.push('\n');
    }
    sql_buf.push_str(line);

    if has_trailing_semicolon(sql_buf) {
        let stmt = std::mem::take(sql_buf);
        if let Err(err) = exec_sql_and_print(backend, &stmt, *mode, *timing) {
            return LineOutcome::Error(err);
        }
    }
    LineOutcome::Continue
}

fn handle_slash_command(
    backend: &mut dyn CliBackend,
    line: &str,
    mode: &mut OutputMode,
    timing: &mut bool,
) -> LineOutcome {
    let parts: Vec<&str> = line.split_whitespace().collect();
    let cmd = parts[0];
    let start = Instant::now();

    let result = match cmd {
        "\\help" | "\\h" | "\\?" => {
            println!("{}", repl_help_text());
            return LineOutcome::Continue;
        }
        "\\quit" | "\\q" => return LineOutcome::Quit,
        "\\mode" => {
            if parts.len() != 2 {
                return LineOutcome::Error("usage: \\mode table|json|csv".to_string());
            }
            match OutputMode::from_str(parts[1]) {
                Ok(m) => {
                    *mode = m;
                    println!("mode: {m}");
                    return LineOutcome::Continue;
                }
                Err(e) => return LineOutcome::Error(e),
            }
        }
        "\\timing" => {
            if parts.len() != 2 {
                return LineOutcome::Error("usage: \\timing on|off".to_string());
            }
            match parts[1].to_ascii_lowercase().as_str() {
                "on" | "true" | "1" => {
                    *timing = true;
                    println!("timing: on");
                    return LineOutcome::Continue;
                }
                "off" | "false" | "0" => {
                    *timing = false;
                    println!("timing: off");
                    return LineOutcome::Continue;
                }
                other => {
                    return LineOutcome::Error(format!(
                        "invalid timing value '{other}': expected on or off"
                    ));
                }
            }
        }
        "\\groups" => backend.list_groups(),
        "\\tables" => backend.list_tables(),
        "\\schema" => backend.show_schema(parts.get(1).copied()),
        "\\shards" => backend.list_shards(parts.get(1).copied()),
        "\\explain" => {
            if parts.len() == 4 && parts[1].eq_ignore_ascii_case("route") {
                backend.explain_route(parts[2], parts[3])
            } else {
                Err("usage: \\explain route <group> <key>".to_string())
            }
        }
        "\\split" => {
            if parts.len() != 3 {
                Err("usage: \\split <shard_id> <key>".to_string())
            } else {
                match parts[1].parse::<u64>() {
                    Ok(shard_id) => backend.split_shard(shard_id, parts[2]),
                    Err(_) => Err(format!("invalid shard_id '{}'", parts[1])),
                }
            }
        }
        "\\compact" => {
            if parts.len() < 2 || parts.len() > 3 {
                Err("usage: \\compact <shard_id> [--rewrite-clamped]".to_string())
            } else {
                let rewrite_clamped = parts.get(2).map(|s| *s == "--rewrite-clamped").unwrap_or(false);
                if parts.len() == 3 && !rewrite_clamped {
                    Err(format!("unknown option '{}' for \\compact", parts[2]))
                } else {
                    match parts[1].parse::<u64>() {
                        Ok(shard_id) => backend.compact_shard(shard_id, rewrite_clamped),
                        Err(_) => Err(format!("invalid shard_id '{}'", parts[1])),
                    }
                }
            }
        }
        "\\health" => backend.health(),
        "\\outbox" => {
            if parts.len() > 2 {
                Err("usage: \\outbox [shard_id]".to_string())
            } else if let Some(raw_id) = parts.get(1) {
                match raw_id.parse::<u64>() {
                    Ok(shard_id) => backend.outbox(Some(shard_id)),
                    Err(_) => Err(format!("invalid shard_id '{raw_id}'")),
                }
            } else {
                backend.outbox(None)
            }
        }
        "\\fsck" => match backend.fsck() {
            Ok(crate::backend::CliResult::Rows(table)) => {
                let has_error = table
                    .columns
                    .iter()
                    .position(|c| c == "status")
                    .is_some_and(|col| {
                        table.rows.iter().any(|r| {
                            r.get(col)
                                .is_some_and(|v| v.eq_ignore_ascii_case("error"))
                        })
                    });
                let rendered = crate::backend::CliResult::Rows(table);
                if has_error {
                    println!("{}", format_result(&rendered, *mode));
                    return LineOutcome::Error("fsck reported one or more errors".to_string());
                }
                Ok(rendered)
            }
            other => other,
        },
        other => Err(format!("unknown command '{other}' (try \\help)")),
    };

    match result {
        Ok(res) => {
            println!("{}", format_result(&res, *mode));
            if *timing {
                println!("Time: {:.3} ms", start.elapsed().as_secs_f64() * 1000.0);
            }
            LineOutcome::Continue
        }
        Err(e) => LineOutcome::Error(e),
    }
}

/// Returns `true` if `buf` ends with a semicolon outside quotes and line/block comments.
fn has_trailing_semicolon(buf: &str) -> bool {
    let mut chars = buf.chars().peekable();
    let mut in_single = false;
    let mut in_double = false;
    let mut in_line_comment = false;
    let mut in_block_comment = false;
    let mut last_sig: Option<char> = None;

    while let Some(ch) = chars.next() {
        if in_line_comment {
            if ch == '\n' {
                in_line_comment = false;
            }
            continue;
        }
        if in_block_comment {
            if ch == '*' && chars.peek() == Some(&'/') {
                let _ = chars.next();
                in_block_comment = false;
            }
            continue;
        }
        if in_single {
            if ch == '\'' {
                if chars.peek() == Some(&'\'') {
                    let _ = chars.next();
                } else {
                    in_single = false;
                }
            }
            last_sig = Some(ch);
            continue;
        }
        if in_double {
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    let _ = chars.next();
                } else {
                    in_double = false;
                }
            }
            last_sig = Some(ch);
            continue;
        }
        match ch {
            '-' if chars.peek() == Some(&'-') => {
                let _ = chars.next();
                in_line_comment = true;
            }
            '/' if chars.peek() == Some(&'*') => {
                let _ = chars.next();
                in_block_comment = true;
            }
            '\'' => {
                in_single = true;
                last_sig = Some(ch);
            }
            '"' => {
                in_double = true;
                last_sig = Some(ch);
            }
            c if c.is_whitespace() => {}
            c => last_sig = Some(c),
        }
    }

    last_sig == Some(';')
}
