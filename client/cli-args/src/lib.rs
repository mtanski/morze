//! Shared, dependency-free CLI connection argument parsing for Morze binaries.
//!
//! Supports:
//! - `--cnode-anchor <path>` / `--cnode-anchor=<path>`
//! - `--cnode-peers <[id=]addr,...>` / `--cnode-peers=<[id=]addr,...>`
//! - `--auth-token <tok>` / `--auth-token=<tok>` (defaults to `MORZE_AUTH_TOKEN` env var)
//!
//! Note: `clap` is not currently exposed via `@crates` in `MODULE.bazel`, so
//! this crate intentionally has zero external dependencies and builds cleanly
//! offline in both Cargo and Bazel.

use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

/// Environment variable supplying the default auth token.
pub const ENV_AUTH_TOKEN: &str = "MORZE_AUTH_TOKEN";

/// Standard process exit code for CLI usage errors.
pub const USAGE_EXIT_CODE: i32 = 2;

/// Parsed entry from `--cnode-peers <[id=]addr,...>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerSpec {
    pub id: Option<u64>,
    pub addr: SocketAddr,
}

/// Shared connection arguments for connecting to a `cnode` cluster.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CnodeConnectArgs {
    pub cnode_anchor: Option<PathBuf>,
    pub cnode_peers: Vec<PeerSpec>,
    pub auth_token: Option<String>,
}

/// Errors produced when parsing or validating [`CnodeConnectArgs`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliArgsError {
    MissingValue(&'static str),
    DuplicateFlag(&'static str),
    UnknownFlag(String),
    InvalidPeer { spec: String, reason: String },
    InvalidAnchor { path: PathBuf, reason: String },
    InvalidAuthToken(&'static str),
    MissingConnectionTarget,
}

impl fmt::Display for CliArgsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CliArgsError::MissingValue(flag) => write!(f, "missing value for {flag}"),
            CliArgsError::DuplicateFlag(flag) => write!(f, "flag {flag} specified more than once"),
            CliArgsError::UnknownFlag(flag) => write!(f, "unknown argument: {flag}"),
            CliArgsError::InvalidPeer { spec, reason } => {
                write!(f, "invalid peer spec {spec:?}: {reason}")
            }
            CliArgsError::InvalidAnchor { path, reason } => {
                write!(f, "invalid --cnode-anchor {}: {reason}", path.display())
            }
            CliArgsError::InvalidAuthToken(reason) => write!(f, "invalid auth token: {reason}"),
            CliArgsError::MissingConnectionTarget => {
                write!(f, "must specify --cnode-anchor or --cnode-peers")
            }
        }
    }
}

impl std::error::Error for CliArgsError {}

/// Parse a single peer specification of the form `[id=]host_ip:port`.
pub fn parse_peer_spec(spec: &str) -> Result<PeerSpec, CliArgsError> {
    let trimmed = spec.trim();
    if trimmed.is_empty() {
        return Err(CliArgsError::InvalidPeer {
            spec: spec.to_string(),
            reason: "empty peer entry".into(),
        });
    }

    let (id, addr_str) = if let Some((id_str, rest)) = trimmed.split_once('=') {
        if rest.contains('=') {
            return Err(CliArgsError::InvalidPeer {
                spec: spec.to_string(),
                reason: "expected at most one '='".into(),
            });
        }
        let id = id_str
            .trim()
            .parse::<u64>()
            .map_err(|e| CliArgsError::InvalidPeer {
                spec: spec.to_string(),
                reason: format!("invalid peer id {id_str:?}: {e}"),
            })?;
        if id == 0 {
            return Err(CliArgsError::InvalidPeer {
                spec: spec.to_string(),
                reason: "peer id must be > 0".into(),
            });
        }
        (Some(id), rest.trim())
    } else {
        (None, trimmed)
    };

    let addr: SocketAddr = addr_str.parse().map_err(|e| CliArgsError::InvalidPeer {
        spec: spec.to_string(),
        reason: format!("invalid socket address {addr_str:?}: {e}"),
    })?;

    Ok(PeerSpec { id, addr })
}

/// Parse a comma-separated list of `[id=]addr` peer specifications.
pub fn parse_peer_list(list: &str) -> Result<Vec<PeerSpec>, CliArgsError> {
    if list.trim().is_empty() {
        return Err(CliArgsError::InvalidPeer {
            spec: list.to_string(),
            reason: "peer list is empty".into(),
        });
    }
    list.split(',').map(parse_peer_spec).collect()
}

/// Validate that an anchor path is non-empty and points to an existing regular file.
pub fn validate_anchor_path(path: &Path) -> Result<PathBuf, CliArgsError> {
    if path.as_os_str().is_empty() {
        return Err(CliArgsError::InvalidAnchor {
            path: path.to_path_buf(),
            reason: "path is empty".into(),
        });
    }
    let meta = std::fs::metadata(path).map_err(|e| CliArgsError::InvalidAnchor {
        path: path.to_path_buf(),
        reason: e.to_string(),
    })?;
    if !meta.is_file() {
        return Err(CliArgsError::InvalidAnchor {
            path: path.to_path_buf(),
            reason: "path is not a regular file".into(),
        });
    }
    Ok(path.to_path_buf())
}

impl CnodeConnectArgs {
    /// Parse arguments strictly using the process environment for `MORZE_AUTH_TOKEN`.
    pub fn parse_from<I, S>(args: I) -> Result<Self, CliArgsError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        Self::from_env_and_args(args, |k| std::env::var(k).ok())
    }

    /// Parse arguments with an injectable environment lookup (ideal for unit tests).
    pub fn from_env_and_args<I, S>(
        args: I,
        env_lookup: impl Fn(&str) -> Option<String>,
    ) -> Result<Self, CliArgsError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut out = Self::default();
        let mut seen_anchor = false;
        let mut seen_peers = false;
        let mut seen_token = false;

        let mut iter = args.into_iter();
        while let Some(raw) = iter.next() {
            let arg = raw.as_ref();
            if let Some(val) = arg.strip_prefix("--cnode-anchor=") {
                if seen_anchor {
                    return Err(CliArgsError::DuplicateFlag("--cnode-anchor"));
                }
                seen_anchor = true;
                out.cnode_anchor = Some(non_empty_anchor(val)?);
            } else if arg == "--cnode-anchor" {
                if seen_anchor {
                    return Err(CliArgsError::DuplicateFlag("--cnode-anchor"));
                }
                let val = iter
                    .next()
                    .ok_or(CliArgsError::MissingValue("--cnode-anchor"))?;
                seen_anchor = true;
                out.cnode_anchor = Some(non_empty_anchor(val.as_ref())?);
            } else if let Some(val) = arg.strip_prefix("--cnode-peers=") {
                if seen_peers {
                    return Err(CliArgsError::DuplicateFlag("--cnode-peers"));
                }
                seen_peers = true;
                out.cnode_peers = parse_peer_list(val)?;
            } else if arg == "--cnode-peers" {
                if seen_peers {
                    return Err(CliArgsError::DuplicateFlag("--cnode-peers"));
                }
                let val = iter
                    .next()
                    .ok_or(CliArgsError::MissingValue("--cnode-peers"))?;
                seen_peers = true;
                out.cnode_peers = parse_peer_list(val.as_ref())?;
            } else if let Some(val) = arg.strip_prefix("--auth-token=") {
                if seen_token {
                    return Err(CliArgsError::DuplicateFlag("--auth-token"));
                }
                seen_token = true;
                out.auth_token = Some(non_empty_token(val)?);
            } else if arg == "--auth-token" {
                if seen_token {
                    return Err(CliArgsError::DuplicateFlag("--auth-token"));
                }
                let val = iter
                    .next()
                    .ok_or(CliArgsError::MissingValue("--auth-token"))?;
                seen_token = true;
                out.auth_token = Some(non_empty_token(val.as_ref())?);
            } else {
                return Err(CliArgsError::UnknownFlag(arg.to_string()));
            }
        }

        if !seen_token {
            if let Some(tok) = env_lookup(ENV_AUTH_TOKEN) {
                if !tok.is_empty() {
                    out.auth_token = Some(tok);
                }
            }
        }

        Ok(out)
    }

    /// Validate that at least one connection target is configured and that any
    /// `--cnode-anchor` path refers to an existing regular file.
    pub fn validate(&self) -> Result<(), CliArgsError> {
        if self.cnode_anchor.is_none() && self.cnode_peers.is_empty() {
            return Err(CliArgsError::MissingConnectionTarget);
        }
        if let Some(ref path) = self.cnode_anchor {
            validate_anchor_path(path)?;
        }
        Ok(())
    }

    /// Return peer socket addresses in configured order.
    pub fn peer_addrs(&self) -> Vec<SocketAddr> {
        self.cnode_peers.iter().map(|p| p.addr).collect()
    }
}

fn non_empty_anchor(val: &str) -> Result<PathBuf, CliArgsError> {
    if val.trim().is_empty() {
        return Err(CliArgsError::InvalidAnchor {
            path: PathBuf::from(val),
            reason: "path is empty".into(),
        });
    }
    Ok(PathBuf::from(val))
}

fn non_empty_token(val: &str) -> Result<String, CliArgsError> {
    if val.is_empty() {
        return Err(CliArgsError::InvalidAuthToken("token must not be empty"));
    }
    Ok(val.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_peer_spec_valid_and_invalid() {
        let p1 = parse_peer_spec("1=127.0.0.1:9000").unwrap();
        assert_eq!(p1.id, Some(1));
        assert_eq!(p1.addr, "127.0.0.1:9000".parse().unwrap());

        let p2 = parse_peer_spec("[::1]:9001").unwrap();
        assert_eq!(p2.id, None);
        assert_eq!(p2.addr, "[::1]:9001".parse().unwrap());

        assert!(matches!(
            parse_peer_spec(""),
            Err(CliArgsError::InvalidPeer { .. })
        ));
        assert!(matches!(
            parse_peer_spec("0=127.0.0.1:9000"),
            Err(CliArgsError::InvalidPeer { .. })
        ));
        assert!(matches!(
            parse_peer_spec("abc=127.0.0.1:9000"),
            Err(CliArgsError::InvalidPeer { .. })
        ));
        assert!(matches!(
            parse_peer_spec("1=2=127.0.0.1:9000"),
            Err(CliArgsError::InvalidPeer { .. })
        ));
        assert!(matches!(
            parse_peer_spec("1=not-an-addr"),
            Err(CliArgsError::InvalidPeer { .. })
        ));
    }

    #[test]
    fn parse_args_flags_equals_and_env_token() {
        let args = CnodeConnectArgs::from_env_and_args(
            [
                "--cnode-anchor=/tmp/anchor.json",
                "--cnode-peers",
                "1=127.0.0.1:7001,2=127.0.0.1:7002",
            ],
            |k| (k == ENV_AUTH_TOKEN).then(|| "secret-from-env".to_string()),
        )
        .unwrap();

        assert_eq!(args.cnode_anchor, Some(PathBuf::from("/tmp/anchor.json")));
        assert_eq!(args.cnode_peers.len(), 2);
        assert_eq!(args.auth_token.as_deref(), Some("secret-from-env"));
        assert_eq!(args.peer_addrs().len(), 2);

        // Explicit flag overrides env token.
        let args2 = CnodeConnectArgs::from_env_and_args(
            ["--cnode-peers=127.0.0.1:7001", "--auth-token=cli-token"],
            |_| Some("env-token".to_string()),
        )
        .unwrap();
        assert_eq!(args2.auth_token.as_deref(), Some("cli-token"));
        args2.validate().unwrap();
    }

    #[test]
    fn parse_args_error_cases_and_anchor_validation() {
        assert_eq!(
            CnodeConnectArgs::from_env_and_args(["--cnode-anchor"], |_| None),
            Err(CliArgsError::MissingValue("--cnode-anchor"))
        );
        assert_eq!(
            CnodeConnectArgs::from_env_and_args(["--cnode-peers="], |_| None).map(|_| ()),
            Err(CliArgsError::InvalidPeer {
                spec: "".into(),
                reason: "peer list is empty".into(),
            })
        );
        assert_eq!(
            CnodeConnectArgs::from_env_and_args(
                ["--cnode-peers=127.0.0.1:1", "--cnode-peers=127.0.0.1:2"],
                |_| None
            ),
            Err(CliArgsError::DuplicateFlag("--cnode-peers"))
        );
        assert_eq!(
            CnodeConnectArgs::from_env_and_args(["--unknown"], |_| None),
            Err(CliArgsError::UnknownFlag("--unknown".into()))
        );
        assert_eq!(
            CnodeConnectArgs::from_env_and_args([] as [&str; 0], |_| None)
                .unwrap()
                .validate(),
            Err(CliArgsError::MissingConnectionTarget)
        );

        let missing = Path::new("/nonexistent/morze-anchor-test-file.json");
        assert!(matches!(
            validate_anchor_path(missing),
            Err(CliArgsError::InvalidAnchor { .. })
        ));
    }

    #[test]
    fn validate_anchor_path_accepts_existing_file() {
        let dir = std::env::temp_dir();
        let path = dir.join(format!("morze-cli-args-test-{}.json", std::process::id()));
        std::fs::write(&path, b"{}").unwrap();
        let res = validate_anchor_path(&path);
        let _ = std::fs::remove_file(&path);
        assert_eq!(res.unwrap(), path);

        // Directory is rejected.
        assert!(matches!(
            validate_anchor_path(&dir),
            Err(CliArgsError::InvalidAnchor { .. })
        ));
    }
}
