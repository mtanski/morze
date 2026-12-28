//! CLI argument parser, slash-command dispatcher, and interactive REPL.

use std::collections::BTreeSet;
use std::fs;
use std::io::{self, BufRead, IsTerminal, Write};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::{Duration, Instant};

use morzedb_client::{AnchorPeer, ClientConfig, MorzeDb};
use rustyline::completion::{Completer, Pair};
use rustyline::error::ReadlineError;
use rustyline::highlight::Highlighter;
use rustyline::hint::Hinter;
use rustyline::history::DefaultHistory;
use rustyline::validate::Validator;
use rustyline::{Context, Editor, Helper};

const SLASH_COMMANDS: &[&str] = &[
    "\\help",
    "\\h",
    "\\?",
    "\\quit",
    "\\q",
    "\\mode",
    "\\x",
    "\\timing",
    "\\i",
    "\\groups",
    "\\tables",
    "\\schema",
    "\\shards",
    "\\use",
    "\\shard",
    "\\scan",
    "\\skipscan",
    "\\explain",
    "\\split",
    "\\compact",
    "\\health",
    "\\stats",
    "\\metrics",
    "\\outbox",
    "\\fsck",
];

struct SlashCompleter;

impl Completer for SlashCompleter {
    type Candidate = Pair;

    fn complete(
        &self,
        line: &str,
        pos: usize,
        _ctx: &Context<'_>,
    ) -> rustyline::Result<(usize, Vec<Pair>)> {
        let prefix = &line[..pos];
        if !prefix.starts_with('\\') || prefix.contains(char::is_whitespace) {
            return Ok((pos, Vec::new()));
        }
        let matches = SLASH_COMMANDS
            .iter()
            .filter(|cmd| cmd.starts_with(prefix))
            .map(|cmd| Pair {
                display: (*cmd).to_string(),
                replacement: (*cmd).to_string(),
            })
            .collect();
        Ok((0, matches))
    }
}

impl Hinter for SlashCompleter {
    type Hint = String;
}

impl Highlighter for SlashCompleter {}

impl Validator for SlashCompleter {}

impl Helper for SlashCompleter {}

fn cluster_history_path() -> Option<PathBuf> {
    std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".morzedb_history"))
}

use crate::backend::{
    format_result_with_options, CliBackend, ClusterBackend, LocalBackend, OutputMode,
};

const DEFAULT_LOCAL_DIR: &str = "morzedb-data";
const DEFAULT_TENANT_ID: &str = "default";
const MAX_INCLUDE_DEPTH: usize = 16;

/// Parsed command-line configuration for `morzedb-cli`.
#[derive(Clone)]
pub struct CliConfig {
    pub local_dir: Option<PathBuf>,
    pub anchor_addr: Option<String>,
    pub cnode_anchor: Option<String>,
    pub tenant_id: Option<String>,
    pub command: Option<String>,
    pub file: Option<PathBuf>,
    pub mode: OutputMode,
    pub timing: bool,
    pub timeout_ms: Option<u64>,
    pub auth_token: Option<String>,
    pub show_help: bool,
}

impl std::fmt::Debug for CliConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CliConfig")
            .field("local_dir", &self.local_dir)
            .field("anchor_addr", &self.anchor_addr)
            .field("cnode_anchor", &self.cnode_anchor)
            .field("tenant_id", &self.tenant_id)
            .field("command", &self.command)
            .field("file", &self.file)
            .field("mode", &self.mode)
            .field("timing", &self.timing)
            .field("timeout_ms", &self.timeout_ms)
            .field(
                "auth_token",
                &self.auth_token.as_ref().map(|_| "<redacted>"),
            )
            .field("show_help", &self.show_help)
            .finish()
    }
}

impl Default for CliConfig {
    fn default() -> Self {
        Self {
            local_dir: None,
            anchor_addr: None,
            cnode_anchor: None,
            tenant_id: None,
            command: None,
            file: None,
            mode: OutputMode::Table,
            timing: false,
            timeout_ms: None,
            auth_token: None,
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
    --anchor <mdnode_addr>   Connect directly to mdnode cluster anchor(s)
    --cnode-anchor <peers>   Discover mdnode anchors via cnode ([ID=]host:port,...)
    --tenant-id <tenant>     Tenant ID for --cnode-anchor discovery (default: default)
    -c <sql>                 Execute SQL statement(s) and exit
    -f <file.sql>            Execute SQL statements from file and exit
    --mode table|json|csv    Output format mode (default: table)
    --json                   Alias for --mode json
    --timeout-ms <ms>        RPC request timeout in milliseconds
    --auth-token <token>     Auth token (prefer MORZEDB_AUTH_TOKEN env var over argv)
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
  \\x                                     Toggle expanded vertical output mode
  \\timing on|off                         Toggle elapsed time reporting
  \\i <file.sql>                          Execute SQL statements from file
  \\groups                                List table groups, strategy, schema version
  \\tables                                List tables, group, placement, parent
  \\schema [group]                        Show canonical normalized DDL
  \\shards [group]                        Show shard IDs, bounds, SST counts
  \\use <group> <key>                     Set active group and routing key
  \\shard <id>                            Set active shard ID
  \\scan <group> <lo> <hi> [limit] [--cf ID]
                                          Range-scan raw KV pairs (default cf=0)
  \\skipscan <group> <plen> <start> [lim] [--cf ID]
                                          Skip-scan distinct key prefixes (default cf=0)
  \\explain route <group> <key>           Show target shard ID and hex routing key
  \\split <shard_id> <key>                Split a shard at the given key
  \\compact <shard_id> [--cf ID] [--major] [--rewrite-clamped]
                                          Trigger compaction on a shard
  \\health                                 Show cluster node health
  \\stats, \\metrics                       Show cluster or local tablet metrics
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
        let (flag, inline_val) = if arg.starts_with("--") {
            match arg.split_once('=') {
                Some((k, v)) => (k, Some(v.to_string())),
                None => (arg.as_str(), None),
            }
        } else {
            (arg.as_str(), None)
        };
        let mut take_val = |name: &str| -> Result<String, String> {
            match inline_val.clone() {
                Some(v) => Ok(v),
                None => iter
                    .next()
                    .ok_or_else(|| format!("missing value for {name}")),
            }
        };

        match flag {
            "--local" => {
                cfg.local_dir = Some(PathBuf::from(take_val("--local")?));
            }
            "--anchor" => {
                cfg.anchor_addr = Some(take_val("--anchor")?);
            }
            "--cnode-anchor" => {
                cfg.cnode_anchor = Some(take_val("--cnode-anchor")?);
            }
            "--tenant-id" => {
                cfg.tenant_id = Some(take_val("--tenant-id")?);
            }
            "-c" => {
                cfg.command = Some(take_val("-c")?);
            }
            "-f" => {
                cfg.file = Some(PathBuf::from(take_val("-f")?));
            }
            "--mode" => {
                cfg.mode = OutputMode::from_str(&take_val("--mode")?)?;
            }
            "--json" => {
                if inline_val.is_some() {
                    return Err("--json does not accept a value".to_string());
                }
                cfg.mode = OutputMode::Json;
            }
            "--timeout-ms" => {
                let raw = take_val("--timeout-ms")?;
                let ms = raw
                    .parse::<u64>()
                    .map_err(|_| format!("invalid value for --timeout-ms: '{raw}'"))?;
                if ms == 0 {
                    return Err("invalid value for --timeout-ms: must be greater than 0".to_string());
                }
                cfg.timeout_ms = Some(ms);
            }
            "--auth-token" => {
                cfg.auth_token = Some(take_val("--auth-token")?);
            }
            "--timing" => {
                if inline_val.is_some() {
                    return Err("--timing does not accept a value".to_string());
                }
                cfg.timing = true;
            }
            "-h" | "--help" => {
                if inline_val.is_some() {
                    return Err(format!("{flag} does not accept a value"));
                }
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
    if cfg.local_dir.is_some() && cfg.cnode_anchor.is_some() {
        return Err("cannot specify both --local and --cnode-anchor".to_string());
    }
    if cfg.anchor_addr.is_some() && cfg.cnode_anchor.is_some() {
        return Err("cannot specify both --anchor and --cnode-anchor".to_string());
    }
    if cfg.tenant_id.is_some() && cfg.cnode_anchor.is_none() {
        return Err("--tenant-id requires --cnode-anchor".to_string());
    }
    if let Some(ref raw_peers) = cfg.cnode_anchor {
        let _ = parse_cnode_peers(raw_peers)?;
    }
    if let Some(ref tid) = cfg.tenant_id {
        const MAX_TENANT_ID_LEN: usize = 128;
        if tid.is_empty()
            || tid.len() > MAX_TENANT_ID_LEN
            || !tid
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return Err(format!(
                "invalid --tenant-id '{tid}': must be 1..={MAX_TENANT_ID_LEN} ASCII alphanumeric, '-', or '_' characters"
            ));
        }
    }
    if cfg.auth_token.is_none() {
        if let Ok(tok) = std::env::var("MORZEDB_AUTH_TOKEN") {
            if !tok.is_empty() {
                cfg.auth_token = Some(tok);
            }
        }
    }
    Ok(cfg)
}

fn parse_cnode_peers(raw: &str) -> Result<Vec<AnchorPeer>, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("invalid --cnode-anchor value: at least one peer is required".to_string());
    }
    let mut peers = Vec::new();
    let mut seen_ids = BTreeSet::new();
    let mut next_auto_id: u64 = 1;
    for segment in trimmed.split(',') {
        let seg = segment.trim();
        if seg.is_empty() {
            return Err(format!("invalid --cnode-anchor value '{raw}': empty peer entry"));
        }
        let (explicit_id, addr_str) = match seg.split_once('=') {
            Some((id_raw, addr_raw)) => {
                let id = id_raw
                    .trim()
                    .parse::<u64>()
                    .map_err(|_| format!("invalid cnode peer id '{id_raw}' in '{seg}'"))?;
                if id == 0 {
                    return Err(format!("invalid cnode peer id 0 in '{seg}': must be > 0"));
                }
                (Some(id), addr_raw.trim())
            }
            None => (None, seg),
        };
        let addr: SocketAddr = addr_str
            .parse()
            .map_err(|e| format!("invalid cnode peer address '{addr_str}': {e}"))?;
        let id = match explicit_id {
            Some(id) => id,
            None => {
                while seen_ids.contains(&next_auto_id) {
                    next_auto_id += 1;
                }
                let id = next_auto_id;
                next_auto_id += 1;
                id
            }
        };
        if !seen_ids.insert(id) {
            return Err(format!("duplicate cnode peer id {id} in --cnode-anchor"));
        }
        peers.push(AnchorPeer {
            id,
            addr: addr.to_string(),
        });
    }
    if peers.is_empty() {
        return Err("invalid --cnode-anchor value: at least one peer is required".to_string());
    }
    Ok(peers)
}

/// Top-level CLI entrypoint.
pub fn run_cli(cfg: CliConfig) -> Result<(), String> {
    if cfg.show_help {
        print!("{}", usage_text());
        return Ok(());
    }

    if let Some(raw_peers) = cfg.cnode_anchor {
        let peers = parse_cnode_peers(&raw_peers)?;
        let tenant_id = cfg
            .tenant_id
            .as_deref()
            .unwrap_or(DEFAULT_TENANT_ID);
        let mut client_cfg = ClientConfig {
            auth_token: cfg.auth_token.map(|t| t.into_bytes()),
            ..Default::default()
        };
        if let Some(ms) = cfg.timeout_ms {
            client_cfg.request_timeout = Duration::from_millis(ms);
        }
        let db = MorzeDb::connect_via_cnode_anchor(peers, tenant_id, client_cfg).map_err(|e| {
            format!(
                "failed to discover/connect via cnode anchor(s) '{raw_peers}' for tenant '{tenant_id}': {e}"
            )
        })?;
        let anchors: Vec<String> = db
            .list_shards(None)
            .ok()
            .map(|routes| {
                routes
                    .into_iter()
                    .map(|r| r.owner_addr)
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect()
            })
            .unwrap_or_default();
        let initial_route = db.list_shards(None).ok().and_then(|routes| {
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

        let history_path = cluster_history_path();
        return run_repl(&mut backend, cfg.mode, cfg.timing, history_path.as_deref());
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
        let mut client_cfg = ClientConfig {
            anchor_addrs: anchors.clone(),
            auth_token: cfg.auth_token.map(|t| t.into_bytes()),
            ..Default::default()
        };
        if let Some(ms) = cfg.timeout_ms {
            client_cfg.request_timeout = Duration::from_millis(ms);
        }
        let db = MorzeDb::connect(client_cfg)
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

        let history_path = cluster_history_path();
        return run_repl(&mut backend, cfg.mode, cfg.timing, history_path.as_deref());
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
    exec_sql_and_print_with_options(backend, sql, mode, timing, false)
}

fn exec_sql_and_print_with_options(
    backend: &mut dyn CliBackend,
    sql: &str,
    mode: OutputMode,
    timing: bool,
    expanded: bool,
) -> Result<(), String> {
    let start = Instant::now();
    let results = backend.execute_sql(sql)?;
    let elapsed = start.elapsed();
    for res in results {
        println!("{}", format_result_with_options(&res, mode, expanded));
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
    let mut expanded = false;

    if io::stdin().is_terminal() {
        let mut editor = Editor::<SlashCompleter, DefaultHistory>::new()
            .map_err(|e| format!("failed to initialize line editor: {e}"))?;
        editor.set_helper(Some(SlashCompleter));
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
                    if !line.trim().is_empty() {
                        let _ = editor.add_history_entry(&line);
                    }
                    match handle_repl_line(
                        backend,
                        &mut sql_buf,
                        &line,
                        &mut mode,
                        &mut timing,
                        &mut expanded,
                        0,
                    ) {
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
            match handle_repl_line(
                backend,
                &mut sql_buf,
                &line,
                &mut mode,
                &mut timing,
                &mut expanded,
                0,
            ) {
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
            if let Err(msg) = exec_sql_and_print_with_options(backend, &stmt, mode, timing, expanded) {
                return Err(msg);
            }
        }
        if had_error {
            return Err("one or more statements failed".to_string());
        }
        return Ok(());
    }

    if !sql_buf.trim().is_empty() {
        if let Err(msg) = exec_sql_and_print_with_options(backend, &sql_buf, mode, timing, expanded) {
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
    expanded: &mut bool,
    include_depth: usize,
) -> LineOutcome {
    let trimmed = line.trim();
    if sql_buf.trim().is_empty() {
        if trimmed.is_empty() {
            return LineOutcome::Continue;
        }
        if trimmed.starts_with('\\') {
            return handle_slash_command(
                backend,
                trimmed,
                mode,
                timing,
                expanded,
                include_depth,
            );
        }
    }

    if !sql_buf.is_empty() {
        sql_buf.push('\n');
    }
    sql_buf.push_str(line);

    if has_trailing_semicolon(sql_buf) {
        let stmt = std::mem::take(sql_buf);
        if let Err(err) = exec_sql_and_print_with_options(backend, &stmt, *mode, *timing, *expanded) {
            return LineOutcome::Error(err);
        }
    }
    LineOutcome::Continue
}

/// Splits a slash command line into arguments, supporting `'single'`, `"double"`,
/// and backslash-escaped spaces so keys with spaces can be passed directly.
pub fn split_slash_args(line: &str) -> Result<Vec<String>, String> {
    let mut args = Vec::new();
    let mut cur = String::new();
    let mut in_token = false;
    let mut quote: Option<char> = None;
    let mut chars = line.chars().peekable();

    while let Some(ch) = chars.next() {
        match quote {
            Some(q) => {
                if ch == '\\' && q == '"' {
                    if let Some(next) = chars.next() {
                        cur.push(next);
                    } else {
                        return Err("trailing backslash in quoted argument".to_string());
                    }
                } else if ch == q {
                    quote = None;
                } else {
                    cur.push(ch);
                }
            }
            None => match ch {
                '\'' | '"' => {
                    in_token = true;
                    quote = Some(ch);
                }
                '\\' => {
                    in_token = true;
                    if let Some(&next) = chars.peek() {
                        if next == '\'' || next == '"' || next == '\\' || next.is_whitespace() {
                            cur.push(chars.next().unwrap());
                        } else {
                            cur.push('\\');
                        }
                    } else {
                        cur.push('\\');
                    }
                }
                c if c.is_whitespace() => {
                    if in_token {
                        args.push(std::mem::take(&mut cur));
                        in_token = false;
                    }
                }
                other => {
                    in_token = true;
                    cur.push(other);
                }
            },
        }
    }

    if let Some(q) = quote {
        return Err(format!("unterminated quote ({q}) in command"));
    }
    if in_token {
        args.push(cur);
    }
    Ok(args)
}

fn handle_slash_command(
    backend: &mut dyn CliBackend,
    line: &str,
    mode: &mut OutputMode,
    timing: &mut bool,
    expanded: &mut bool,
    include_depth: usize,
) -> LineOutcome {
    let parts = match split_slash_args(line) {
        Ok(p) => p,
        Err(e) => return LineOutcome::Error(e),
    };
    if parts.is_empty() {
        return LineOutcome::Continue;
    }
    let cmd = parts[0].as_str();
    let start = Instant::now();

    let result = match cmd {
        "\\help" | "\\h" | "\\?" => {
            println!("{}", repl_help_text());
            return LineOutcome::Continue;
        }
        "\\quit" | "\\q" => return LineOutcome::Quit,
        "\\x" => {
            if parts.len() == 1 {
                *expanded = !*expanded;
            } else if parts.len() == 2 {
                match parts[1].to_ascii_lowercase().as_str() {
                    "on" | "true" | "1" => *expanded = true,
                    "off" | "false" | "0" => *expanded = false,
                    other => {
                        return LineOutcome::Error(format!(
                            "invalid \\x value '{other}': expected on or off"
                        ));
                    }
                }
            } else {
                return LineOutcome::Error("usage: \\x [on|off]".to_string());
            }
            println!(
                "Expanded display is {}.",
                if *expanded { "on" } else { "off" }
            );
            return LineOutcome::Continue;
        }
        "\\i" => {
            if parts.len() != 2 {
                return LineOutcome::Error("usage: \\i <file.sql>".to_string());
            }
            if include_depth >= MAX_INCLUDE_DEPTH {
                return LineOutcome::Error(format!(
                    "include nesting depth exceeded (max {MAX_INCLUDE_DEPTH})"
                ));
            }
            let path = &parts[1];
            match fs::read_to_string(path) {
                Ok(content) => {
                    let mut include_sql_buf = String::new();
                    for include_line in content.lines() {
                        match handle_repl_line(
                            backend,
                            &mut include_sql_buf,
                            include_line,
                            mode,
                            timing,
                            expanded,
                            include_depth + 1,
                        ) {
                            LineOutcome::Continue => {}
                            LineOutcome::Quit => return LineOutcome::Quit,
                            LineOutcome::Error(msg) => return LineOutcome::Error(msg),
                        }
                    }
                    if !include_sql_buf.trim().is_empty() {
                        if let Err(e) = exec_sql_and_print_with_options(
                            backend,
                            &include_sql_buf,
                            *mode,
                            *timing,
                            *expanded,
                        ) {
                            return LineOutcome::Error(e);
                        }
                    }
                    return LineOutcome::Continue;
                }
                Err(e) => {
                    return LineOutcome::Error(format!("failed to read SQL file '{path}': {e}"));
                }
            }
        }
        "\\mode" => {
            if parts.len() != 2 {
                return LineOutcome::Error("usage: \\mode table|json|csv".to_string());
            }
            match OutputMode::from_str(&parts[1]) {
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
        "\\schema" => backend.show_schema(parts.get(1).map(String::as_str)),
        "\\shards" => backend.list_shards(parts.get(1).map(String::as_str)),
        "\\use" => {
            if parts.len() != 3 {
                Err("usage: \\use <group> <key>".to_string())
            } else {
                backend.use_route(&parts[1], &parts[2])
            }
        }
        "\\shard" => {
            if parts.len() != 2 {
                Err("usage: \\shard <id>".to_string())
            } else {
                match parts[1].parse::<u64>() {
                    Ok(id) => backend.use_shard(id),
                    Err(_) => Err(format!("invalid shard_id '{}'", parts[1])),
                }
            }
        }
        "\\scan" => parse_scan_command(backend, &parts),
        "\\skipscan" => parse_skipscan_command(backend, &parts),
        "\\explain" => {
            if parts.len() == 4 && parts[1].eq_ignore_ascii_case("route") {
                backend.explain_route(&parts[2], &parts[3])
            } else {
                Err("usage: \\explain route <group> <key>".to_string())
            }
        }
        "\\split" => {
            if parts.len() != 3 {
                Err("usage: \\split <shard_id> <key>".to_string())
            } else {
                match parts[1].parse::<u64>() {
                    Ok(shard_id) => backend.split_shard(shard_id, &parts[2]),
                    Err(_) => Err(format!("invalid shard_id '{}'", parts[1])),
                }
            }
        }
        "\\compact" => parse_compact_command(backend, &parts),
        "\\health" => backend.health(),
        "\\stats" | "\\metrics" => backend.stats(),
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
                    println!("{}", format_result_with_options(&rendered, *mode, *expanded));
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
            println!("{}", format_result_with_options(&res, *mode, *expanded));
            if *timing {
                println!("Time: {:.3} ms", start.elapsed().as_secs_f64() * 1000.0);
            }
            LineOutcome::Continue
        }
        Err(e) => LineOutcome::Error(e),
    }
}

fn parse_compact_command(
    backend: &mut dyn CliBackend,
    parts: &[String],
) -> Result<crate::backend::CliResult, String> {
    if parts.len() < 2 {
        return Err("usage: \\compact <shard_id> [--cf ID] [--major] [--rewrite-clamped]".to_string());
    }
    let shard_id = parts[1]
        .parse::<u64>()
        .map_err(|_| format!("invalid shard_id '{}'", parts[1]))?;
    let mut cf_id: Option<u32> = None;
    let mut major = false;
    let mut rewrite_clamped = false;
    let mut i = 2;
    while i < parts.len() {
        match parts[i].as_str() {
            "--major" => {
                major = true;
            }
            "--rewrite-clamped" => {
                rewrite_clamped = true;
            }
            "--cf" => {
                if cf_id.is_some() {
                    return Err("duplicate --cf option for \\compact".to_string());
                }
                i += 1;
                let raw = parts
                    .get(i)
                    .ok_or_else(|| "missing value for --cf".to_string())?;
                cf_id = Some(
                    raw.parse::<u32>()
                        .map_err(|_| format!("invalid --cf value '{raw}'"))?,
                );
            }
            other => {
                if let Some(raw) = other.strip_prefix("--cf=") {
                    if cf_id.is_some() {
                        return Err("duplicate --cf option for \\compact".to_string());
                    }
                    cf_id = Some(
                        raw.parse::<u32>()
                            .map_err(|_| format!("invalid --cf value '{raw}'"))?,
                    );
                } else {
                    return Err(format!("unknown option '{other}' for \\compact"));
                }
            }
        }
        i += 1;
    }
    backend.compact_shard_with_options(shard_id, cf_id, major, rewrite_clamped)
}

fn parse_scan_command(
    backend: &mut dyn CliBackend,
    parts: &[String],
) -> Result<crate::backend::CliResult, String> {
    if parts.len() < 4 {
        return Err("usage: \\scan <group> <lo> <hi> [limit] [--cf ID]".to_string());
    }
    let group = &parts[1];
    let lo = &parts[2];
    let hi = &parts[3];
    let (limit, cf_id) = parse_limit_and_cf(&parts[4..], "\\scan")?;
    backend.scan_range_cf(group, cf_id, lo, hi, limit)
}

fn parse_skipscan_command(
    backend: &mut dyn CliBackend,
    parts: &[String],
) -> Result<crate::backend::CliResult, String> {
    if parts.len() < 4 {
        return Err("usage: \\skipscan <group> <prefix_len> <start> [limit] [--cf ID]".to_string());
    }
    let group = &parts[1];
    let prefix_len = parts[2]
        .parse::<u32>()
        .map_err(|_| format!("invalid prefix_len '{}'", parts[2]))?;
    let start = &parts[3];
    let (limit, cf_id) = parse_limit_and_cf(&parts[4..], "\\skipscan")?;
    backend.skip_scan_cf(group, cf_id, prefix_len, start, limit)
}

fn parse_limit_and_cf(args: &[String], cmd: &str) -> Result<(u32, u32), String> {
    let mut limit: Option<u32> = None;
    let mut cf_id: Option<u32> = None;
    let mut i = 0;
    while i < args.len() {
        let token = args[i].as_str();
        if token == "--cf" {
            if cf_id.is_some() {
                return Err(format!("duplicate --cf option for {cmd}"));
            }
            i += 1;
            let raw = args
                .get(i)
                .ok_or_else(|| "missing value for --cf".to_string())?;
            cf_id = Some(
                raw.parse::<u32>()
                    .map_err(|_| format!("invalid --cf value '{raw}'"))?,
            );
        } else if let Some(raw) = token.strip_prefix("--cf=") {
            if cf_id.is_some() {
                return Err(format!("duplicate --cf option for {cmd}"));
            }
            cf_id = Some(
                raw.parse::<u32>()
                    .map_err(|_| format!("invalid --cf value '{raw}'"))?,
            );
        } else if token.starts_with("--") {
            return Err(format!("unknown option '{token}' for {cmd}"));
        } else if limit.is_none() {
            limit = Some(
                token
                    .parse::<u32>()
                    .map_err(|_| format!("invalid limit '{token}'"))?,
            );
        } else {
            return Err(format!("unexpected extra argument '{token}' for {cmd}"));
        }
        i += 1;
    }
    Ok((limit.unwrap_or(64), cf_id.unwrap_or(0)))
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
