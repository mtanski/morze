//! Client configuration, retry policy, tenant validation, and collision-free
//! instance ID minting for `morzedb-client`.

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cnode::wire::Anchor;
use morzedb_proto::{MAX_AUTH_TOKEN_BYTES, MAX_ROUTES_PER_PAGE};

use crate::error::DbClientError;

/// Maximum allowed length for `tenant_id`.
pub const MAX_TENANT_ID_LEN: usize = 128;

/// Default per-RPC timeout.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Default interactive transaction TTL.
pub const DEFAULT_TX_TTL: Duration = Duration::from_secs(30);

/// Default base exponential backoff on transient retryable errors.
pub const DEFAULT_RETRY_BASE_BACKOFF: Duration = Duration::from_millis(10);

/// Default ceiling for exponential retry backoff.
pub const DEFAULT_RETRY_MAX_BACKOFF: Duration = Duration::from_secs(2);

/// Default maximum retry attempts after the initial try.
pub const DEFAULT_MAX_RETRIES: usize = 5;

/// Default page limit for `SyncRoutes` pagination.
pub const DEFAULT_ROUTE_SYNC_LIMIT: u32 = 256;

static INSTANCE_ID_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Mint a non-zero high-entropy 64-bit `client_instance_id`.
///
/// Mixes two independent `RandomState` hashes, the process ID, wall-clock
/// nanoseconds, and a process-local monotonic counter so concurrent clients
/// created within the same nanosecond never collide.
pub fn mint_client_instance_id() -> u64 {
    let mut h1 = RandomState::new().build_hasher();
    let mut h2 = RandomState::new().build_hasher();
    let pid = u64::from(std::process::id());
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(1);
    let seq = INSTANCE_ID_COUNTER.fetch_add(1, Ordering::Relaxed);
    h1.write_u64(pid);
    h1.write_u64(nanos);
    h1.write_u64(seq);
    h2.write_u64(seq.rotate_left(17) ^ pid);
    h2.write_u64(nanos.rotate_right(13));
    let mixed = h1.finish() ^ h2.finish().rotate_left(31) ^ seq.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    if mixed == 0 {
        1
    } else {
        mixed
    }
}

/// Validate a `tenant_id` against `dbnode` naming rules.
pub fn validate_tenant_id(tenant_id: &str) -> Result<(), DbClientError> {
    if tenant_id.is_empty() {
        return Err(DbClientError::InvalidArgument(
            "tenant_id must not be empty".to_string(),
        ));
    }
    if tenant_id.len() > MAX_TENANT_ID_LEN {
        return Err(DbClientError::InvalidArgument(format!(
            "tenant_id length {} exceeds max {MAX_TENANT_ID_LEN}",
            tenant_id.len()
        )));
    }
    if !tenant_id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(DbClientError::InvalidArgument(format!(
            "invalid tenant_id '{tenant_id}': only ASCII alphanumeric, '-', and '_' are allowed"
        )));
    }
    Ok(())
}

/// Action returned by [`RetryPolicy::decide`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryAction {
    /// Do not retry; propagate the error directly.
    NoRetry,
    /// Refresh routes from peers and retry after optional backoff.
    RefreshAndRetry(Duration),
    /// Sleep for the specified backoff and retry without forcing a route refresh.
    BackoffAndRetry(Duration),
}

/// Bounded exponential-backoff retry policy shared across client paths.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    pub base_backoff: Duration,
    pub max_backoff: Duration,
    pub max_retries: usize,
}

impl RetryPolicy {
    /// Compute the bounded exponential backoff duration for retry `attempt` (0-indexed).
    pub fn backoff_for(&self, attempt: usize) -> Duration {
        let shift = attempt.min(20) as u32;
        let factor = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
        let scaled = self.base_backoff.saturating_mul(factor);
        scaled.min(self.max_backoff)
    }

    /// Decide whether and how to retry `err` after retry index `attempt` (0-indexed).
    pub fn decide(&self, err: &DbClientError, attempt: usize) -> RetryAction {
        if attempt >= self.max_retries {
            return RetryAction::NoRetry;
        }
        if err.is_routing_error() {
            let delay = if matches!(err, DbClientError::ShardSplitting { .. }) {
                self.backoff_for(attempt)
            } else {
                Duration::ZERO
            };
            RetryAction::RefreshAndRetry(delay)
        } else if err.is_overloaded() {
            RetryAction::BackoffAndRetry(self.backoff_for(attempt))
        } else {
            RetryAction::NoRetry
        }
    }
}

/// Configuration for [`crate::MorzeDbClient`], [`crate::FiberDbReactor`], and
/// [`crate::TokioDbClient`].
#[derive(Debug, Clone)]
pub struct DbClientConfig {
    pub seed_addrs: Vec<SocketAddr>,
    pub cnode_anchor: Option<Anchor>,
    pub tenant_id: String,
    pub auth_token: Option<Vec<u8>>,
    pub transport_auth_token: Option<Vec<u8>>,
    pub request_timeout: Duration,
    pub tx_ttl: Duration,
    pub retry_base_backoff: Duration,
    pub retry_max_backoff: Duration,
    pub max_retries: usize,
    pub route_sync_limit: u32,
}

impl Default for DbClientConfig {
    fn default() -> Self {
        Self {
            seed_addrs: Vec::new(),
            cnode_anchor: None,
            tenant_id: "default".to_string(),
            auth_token: None,
            transport_auth_token: None,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            tx_ttl: DEFAULT_TX_TTL,
            retry_base_backoff: DEFAULT_RETRY_BASE_BACKOFF,
            retry_max_backoff: DEFAULT_RETRY_MAX_BACKOFF,
            max_retries: DEFAULT_MAX_RETRIES,
            route_sync_limit: DEFAULT_ROUTE_SYNC_LIMIT,
        }
    }
}

impl DbClientConfig {
    /// Create a config targeting `seed_addrs` with safe production defaults.
    pub fn new(seed_addrs: Vec<SocketAddr>) -> Self {
        Self {
            seed_addrs,
            ..Self::default()
        }
    }

    pub fn with_seed_addrs(mut self, seed_addrs: Vec<SocketAddr>) -> Self {
        self.seed_addrs = seed_addrs;
        self
    }

    pub fn with_cnode_anchor(mut self, anchor: Anchor) -> Self {
        self.cnode_anchor = Some(anchor);
        self
    }

    pub fn with_tenant_id(mut self, tenant_id: impl Into<String>) -> Self {
        self.tenant_id = tenant_id.into();
        self
    }

    pub fn with_auth_token(mut self, token: Vec<u8>) -> Self {
        self.auth_token = Some(token);
        self
    }

    pub fn with_transport_auth_token(mut self, token: Vec<u8>) -> Self {
        self.transport_auth_token = Some(token);
        self
    }

    pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    pub fn with_tx_ttl(mut self, ttl: Duration) -> Self {
        self.tx_ttl = ttl;
        self
    }

    pub fn with_retry_base_backoff(mut self, backoff: Duration) -> Self {
        self.retry_base_backoff = backoff;
        self
    }

    pub fn with_retry_max_backoff(mut self, backoff: Duration) -> Self {
        self.retry_max_backoff = backoff;
        self
    }

    pub fn with_max_retries(mut self, max_retries: usize) -> Self {
        self.max_retries = max_retries;
        self
    }

    pub fn with_route_sync_limit(mut self, limit: u32) -> Self {
        self.route_sync_limit = limit;
        self
    }

    /// Return the derived [`RetryPolicy`].
    pub fn retry_policy(&self) -> RetryPolicy {
        RetryPolicy {
            base_backoff: self.retry_base_backoff,
            max_backoff: self.retry_max_backoff,
            max_retries: self.max_retries,
        }
    }

    /// Validate all client configuration fields.
    pub fn validate(&self) -> Result<(), DbClientError> {
        validate_tenant_id(&self.tenant_id)?;
        if self.seed_addrs.is_empty() {
            return Err(DbClientError::InvalidArgument(
                "seed_addrs must not be empty (cnode leases do not publish dbnode socket addresses)"
                    .to_string(),
            ));
        }
        if self.request_timeout.is_zero() {
            return Err(DbClientError::InvalidArgument(
                "request_timeout must be greater than zero".to_string(),
            ));
        }
        if self.tx_ttl.is_zero() {
            return Err(DbClientError::InvalidArgument(
                "tx_ttl must be greater than zero".to_string(),
            ));
        }
        if self.retry_max_backoff < self.retry_base_backoff {
            return Err(DbClientError::InvalidArgument(
                "retry_max_backoff must be >= retry_base_backoff".to_string(),
            ));
        }
        if self.route_sync_limit == 0 {
            return Err(DbClientError::InvalidArgument(
                "route_sync_limit must be greater than zero".to_string(),
            ));
        }
        if self.route_sync_limit as usize > MAX_ROUTES_PER_PAGE {
            return Err(DbClientError::InvalidArgument(format!(
                "route_sync_limit {} exceeds MAX_ROUTES_PER_PAGE ({MAX_ROUTES_PER_PAGE})",
                self.route_sync_limit
            )));
        }
        if let Some(ref tok) = self.auth_token {
            if tok.len() > MAX_AUTH_TOKEN_BYTES {
                return Err(DbClientError::InvalidArgument(format!(
                    "auth_token length {} exceeds MAX_AUTH_TOKEN_BYTES ({MAX_AUTH_TOKEN_BYTES})",
                    tok.len()
                )));
            }
        }
        if let Some(ref tok) = self.transport_auth_token {
            if tok.len() > MAX_AUTH_TOKEN_BYTES {
                return Err(DbClientError::InvalidArgument(format!(
                    "transport_auth_token length {} exceeds MAX_AUTH_TOKEN_BYTES ({MAX_AUTH_TOKEN_BYTES})",
                    tok.len()
                )));
            }
        }
        Ok(())
    }
}

pub(crate) fn duration_to_ms_u64(d: Duration) -> u64 {
    d.as_millis().min(u128::from(u64::MAX)) as u64
}
