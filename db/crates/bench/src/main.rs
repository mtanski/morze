//! CLI binary for `morzedb-bench`.

use std::path::PathBuf;
use std::process;
use std::str::FromStr;

use morzedb_bench::{run_bench, BenchConfig, Workload};

fn print_usage() {
    eprintln!(
        "Usage: morzedb-bench [OPTIONS]\n\
         \n\
         Options:\n\
           --workload <NAME>   oltp-kv | range-scan | skip-scan | split-under-load (default: oltp-kv)\n\
           --ops <N>           Number of benchmark operations (default: 500)\n\
           --keys <N>          Number of distinct keys in the working set (default: 100)\n\
           --prefixes <N>      Number of distinct prefixes for scan workloads (default: 16)\n\
           --anchor <ADDR>     Connect to an existing mdnode anchor address instead of in-process server\n\
           --data-dir <PATH>   Data directory for in-process server (default: temp dir)\n\
           --auth-token <TOK>  Auth token for cluster RPCs (prefer MORZEDB_AUTH_TOKEN env var)\n\
           --json              Emit metrics as JSON\n\
           -h, --help          Show this help message"
    );
}

fn parse_args<I>(args: I) -> Result<Option<BenchConfig>, String>
where
    I: IntoIterator<Item = String>,
{
    let mut cfg = BenchConfig::default();
    let mut iter = args.into_iter();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "-h" | "--help" => {
                print_usage();
                return Ok(None);
            }
            "--workload" => {
                let val = iter
                    .next()
                    .ok_or_else(|| "missing value for --workload".to_string())?;
                cfg.workload = Workload::from_str(&val)?;
            }
            "--ops" => {
                let val = iter
                    .next()
                    .ok_or_else(|| "missing value for --ops".to_string())?;
                cfg.ops = val
                    .parse::<usize>()
                    .map_err(|e| format!("invalid --ops value '{val}': {e}"))?;
            }
            "--keys" => {
                let val = iter
                    .next()
                    .ok_or_else(|| "missing value for --keys".to_string())?;
                cfg.keys = val
                    .parse::<usize>()
                    .map_err(|e| format!("invalid --keys value '{val}': {e}"))?;
            }
            "--prefixes" => {
                let val = iter
                    .next()
                    .ok_or_else(|| "missing value for --prefixes".to_string())?;
                cfg.prefixes = val
                    .parse::<usize>()
                    .map_err(|e| format!("invalid --prefixes value '{val}': {e}"))?;
            }
            "--anchor" => {
                let val = iter
                    .next()
                    .ok_or_else(|| "missing value for --anchor".to_string())?;
                cfg.anchor_addr = Some(val);
            }
            "--data-dir" => {
                let val = iter
                    .next()
                    .ok_or_else(|| "missing value for --data-dir".to_string())?;
                cfg.data_dir = PathBuf::from(val);
                cfg.cleanup_data_dir = false;
            }
            "--auth-token" => {
                let val = iter
                    .next()
                    .ok_or_else(|| "missing value for --auth-token".to_string())?;
                cfg.auth_token = Some(val.into_bytes());
            }
            "--json" => {
                cfg.json = true;
            }
            other => {
                return Err(format!("unknown argument '{other}'"));
            }
        }
    }
    if cfg.auth_token.is_none() {
        if let Ok(tok) = std::env::var("MORZEDB_AUTH_TOKEN") {
            if !tok.is_empty() {
                cfg.auth_token = Some(tok.into_bytes());
            }
        }
    }
    Ok(Some(cfg))
}

fn main() {
    let cfg = match parse_args(std::env::args().skip(1)) {
        Ok(Some(c)) => c,
        Ok(None) => return,
        Err(err) => {
            eprintln!("error: {err}");
            print_usage();
            process::exit(2);
        }
    };

    let emit_json = cfg.json;
    match run_bench(cfg) {
        Ok(report) => {
            if emit_json {
                match serde_json::to_string_pretty(&report) {
                    Ok(json) => println!("{json}"),
                    Err(e) => {
                        eprintln!("error: failed to serialize report: {e}");
                        process::exit(1);
                    }
                }
            } else {
                println!("{}", report.format_human());
            }
            if report.failed > 0 {
                process::exit(1);
            }
        }
        Err(err) => {
            eprintln!("error: {err}");
            process::exit(1);
        }
    }
}
