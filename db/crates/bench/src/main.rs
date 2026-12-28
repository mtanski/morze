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
           --anchor <ADDR>     Connect to an existing dbnode anchor address instead of in-process server\n\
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
            "-h" | "--help" => {
                if inline_val.is_some() {
                    return Err(format!("{flag} does not accept a value"));
                }
                print_usage();
                return Ok(None);
            }
            "--workload" => {
                let val = take_val("--workload")?;
                cfg.workload = Workload::from_str(&val)?;
            }
            "--ops" => {
                let val = take_val("--ops")?;
                cfg.ops = val
                    .parse::<usize>()
                    .map_err(|e| format!("invalid --ops value '{val}': {e}"))?;
            }
            "--keys" => {
                let val = take_val("--keys")?;
                cfg.keys = val
                    .parse::<usize>()
                    .map_err(|e| format!("invalid --keys value '{val}': {e}"))?;
            }
            "--prefixes" => {
                let val = take_val("--prefixes")?;
                cfg.prefixes = val
                    .parse::<usize>()
                    .map_err(|e| format!("invalid --prefixes value '{val}': {e}"))?;
            }
            "--anchor" => {
                cfg.anchor_addr = Some(take_val("--anchor")?);
            }
            "--data-dir" => {
                let val = take_val("--data-dir")?;
                cfg.data_dir = PathBuf::from(val);
                cfg.cleanup_data_dir = false;
            }
            "--auth-token" => {
                let val = take_val("--auth-token")?;
                cfg.auth_token = Some(val.into_bytes());
            }
            "--json" => {
                if inline_val.is_some() {
                    return Err("--json does not accept a value".to_string());
                }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_args_supports_equals_syntax() {
        let cfg = parse_args([
            "--workload=range-scan".to_string(),
            "--ops=123".to_string(),
            "--keys=45".to_string(),
            "--prefixes=7".to_string(),
            "--anchor=127.0.0.1:9000".to_string(),
            "--data-dir=/tmp/morzedb-bench-test".to_string(),
            "--auth-token=tok123".to_string(),
            "--json".to_string(),
        ])
        .expect("parse should succeed")
        .expect("not help");
        assert_eq!(cfg.workload, Workload::RangeScan);
        assert_eq!(cfg.ops, 123);
        assert_eq!(cfg.keys, 45);
        assert_eq!(cfg.prefixes, 7);
        assert_eq!(cfg.anchor_addr.as_deref(), Some("127.0.0.1:9000"));
        assert_eq!(cfg.data_dir, PathBuf::from("/tmp/morzedb-bench-test"));
        assert!(!cfg.cleanup_data_dir);
        assert_eq!(cfg.auth_token.as_deref(), Some(b"tok123".as_slice()));
        assert!(cfg.json);

        assert!(parse_args(["--json=true".to_string()]).is_err());
        assert!(parse_args(["--help=1".to_string()]).is_err());
    }
}
