//! Embedded and cluster CLI library for `morzedb`.

pub mod backend;
pub mod repl;

pub use backend::{
    format_csv, format_expanded, format_json, format_result, format_result_with_options,
    format_table, CliBackend, CliResult, ClusterBackend, LocalBackend, LocalShardMeta, OutputMode,
    QueryTable,
};
pub use repl::{parse_args, run_cli, run_repl, CliArgs, CliConfig};
