//! Pluggable, zero-dependency, lane-safe authentication and authorization
//! primitives for Morze.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::hint::black_box;
use std::sync::Arc;

/// Errors returned by authenticators, authorizers, and the lane auth cache.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthError {
    /// Credential buffer was empty.
    MissingCredential,
    /// Credential did not match any known identity or was malformed.
    InvalidCredential,
    /// Credential or principal has expired at `now_ms`.
    Expired { expires_at_ms: u64, now_ms: u64 },
    /// Principal tenant does not match the target resource tenant.
    TenantMismatch { expected: String, actual: String },
    /// Request was explicitly denied by policy or guard.
    Denied(&'static str),
}

impl fmt::Display for AuthError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AuthError::MissingCredential => write!(f, "missing credential"),
            AuthError::InvalidCredential => write!(f, "invalid credential"),
            AuthError::Expired {
                expires_at_ms,
                now_ms,
            } => write!(
                f,
                "credential expired at {expires_at_ms} ms (now {now_ms} ms)"
            ),
            AuthError::TenantMismatch { expected, actual } => {
                write!(f, "tenant mismatch: expected '{expected}', got '{actual}'")
            }
            AuthError::Denied(reason) => write!(f, "access denied: {reason}"),
        }
    }
}

impl std::error::Error for AuthError {}

/// Operation class checked by an [`Authorizer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Action {
    Read,
    Write,
    Ddl,
    Admin,
}

/// Target resource for an authorization check.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Resource {
    pub tenant_id: String,
    pub namespace: String,
    pub name: String,
}

impl Resource {
    pub fn new(
        tenant_id: impl Into<String>,
        namespace: impl Into<String>,
        name: impl Into<String>,
    ) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            namespace: namespace.into(),
            name: name.into(),
        }
    }
}

/// Authenticated caller identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Principal {
    pub tenant_id: String,
    pub subject_id: String,
    pub roles: Vec<String>,
    pub expires_at_ms: Option<u64>,
}

impl Principal {
    /// Returns `true` if the principal has an expiration timestamp at or before `now_ms`.
    pub fn is_expired(&self, now_ms: u64) -> bool {
        self.expires_at_ms.is_some_and(|exp| now_ms >= exp)
    }

    /// Returns `true` if the principal holds the exact role name.
    pub fn has_role(&self, role: &str) -> bool {
        self.roles.iter().any(|r| r == role)
    }
}

/// Verifies raw credentials and resolves them to a [`Principal`].
pub trait Authenticator: Send + Sync {
    fn authenticate(&self, credential: &[u8], now_ms: u64) -> Result<Principal, AuthError>;
}

/// Checks whether a [`Principal`] may perform an [`Action`] on a [`Resource`].
pub trait Authorizer: Send + Sync {
    fn authorize(
        &self,
        principal: &Principal,
        resource: &Resource,
        action: Action,
    ) -> Result<(), AuthError>;
}

/// Byte slice equality comparison that avoids early exit on byte mismatches.
///
/// Accumulates XOR differences across `max(a.len(), b.len())` bytes without
/// short-circuiting on the first mismatched byte or on length inequality.
/// Execution time depends on `max(a.len(), b.len())`, not on which byte differs.
pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff: usize = a.len() ^ b.len();
    let max_len = a.len().max(b.len());
    for i in 0..max_len {
        let x = a.get(i).copied().unwrap_or(0);
        let y = b.get(i).copied().unwrap_or(0);
        diff |= usize::from(x ^ y);
    }
    black_box(diff) == 0
}

/// Zero-cost permissive authenticator and authorizer for local dev and benchmarks.
#[derive(Debug, Clone, Default)]
pub struct AllowAllAuth {
    default_tenant: String,
}

impl AllowAllAuth {
    /// Creates an `AllowAllAuth` that assigns an empty `tenant_id`.
    pub fn new() -> Self {
        Self {
            default_tenant: String::new(),
        }
    }

    /// Creates an `AllowAllAuth` that assigns the given default `tenant_id`.
    pub fn with_default_tenant(default_tenant: impl Into<String>) -> Self {
        Self {
            default_tenant: default_tenant.into(),
        }
    }
}

impl Authenticator for AllowAllAuth {
    fn authenticate(&self, _credential: &[u8], _now_ms: u64) -> Result<Principal, AuthError> {
        Ok(Principal {
            tenant_id: self.default_tenant.clone(),
            subject_id: "anonymous".to_string(),
            roles: vec!["admin".to_string()],
            expires_at_ms: None,
        })
    }
}

impl Authorizer for AllowAllAuth {
    fn authorize(
        &self,
        _principal: &Principal,
        _resource: &Resource,
        _action: Action,
    ) -> Result<(), AuthError> {
        Ok(())
    }
}

/// Fixed comparison window size in bytes for [`StaticTokenAuth`].
pub const MAX_STATIC_TOKEN_LEN: usize = 256;

/// Constant-iteration equality over a fixed [`MAX_STATIC_TOKEN_LEN`]-byte window.
///
/// Always iterates across all [`MAX_STATIC_TOKEN_LEN`] positions without early
/// exit or branching on matched bytes, avoiding length leakage for tokens
/// within the fixed window. Returns `1` on exact match and `0` otherwise.
#[inline]
fn ct_eq_fixed_256(a: &[u8], b: &[u8]) -> u64 {
    let mut diff: usize = a.len() ^ b.len();
    diff |= usize::from(a.len() > MAX_STATIC_TOKEN_LEN);
    diff |= usize::from(b.len() > MAX_STATIC_TOKEN_LEN);

    let mut i = 0usize;
    while i < MAX_STATIC_TOKEN_LEN {
        let x = if i < a.len() { a[i] } else { 0 };
        let y = if i < b.len() { b[i] } else { 0 };
        diff |= usize::from(x ^ y);
        i += 1;
    }

    let d = black_box(diff);
    let is_nonzero = (d | d.wrapping_neg()) >> (usize::BITS - 1);
    (is_nonzero ^ 1) as u64
}

/// Authenticator backed by an in-memory list of static bearer tokens.
///
/// Scans all configured entries using fixed-window constant-iteration
/// comparisons and branchless index selection so neither match position nor
/// token length (within [`MAX_STATIC_TOKEN_LEN`]) is leaked through timing.
#[derive(Debug, Clone, Default)]
pub struct StaticTokenAuth {
    tokens: Vec<(Vec<u8>, Principal)>,
}

impl StaticTokenAuth {
    pub fn new() -> Self {
        Self { tokens: Vec::new() }
    }

    pub fn with_token(mut self, token: impl Into<Vec<u8>>, principal: Principal) -> Self {
        self.add_token(token, principal);
        self
    }

    pub fn add_token(&mut self, token: impl Into<Vec<u8>>, principal: Principal) {
        let _ = self.try_add_token(token, principal);
    }

    /// Validates and registers a static bearer token.
    ///
    /// Rejects empty tokens (`AuthError::MissingCredential`) and tokens longer
    /// than [`MAX_STATIC_TOKEN_LEN`] (`AuthError::InvalidCredential`).
    pub fn try_add_token(
        &mut self,
        token: impl Into<Vec<u8>>,
        principal: Principal,
    ) -> Result<(), AuthError> {
        let token = token.into();
        if token.is_empty() {
            return Err(AuthError::MissingCredential);
        }
        if token.len() > MAX_STATIC_TOKEN_LEN {
            return Err(AuthError::InvalidCredential);
        }
        self.tokens.push((token, principal));
        Ok(())
    }

    pub fn len(&self) -> usize {
        self.tokens.len()
    }

    pub fn is_empty(&self) -> bool {
        self.tokens.is_empty()
    }
}

impl Authenticator for StaticTokenAuth {
    fn authenticate(&self, credential: &[u8], now_ms: u64) -> Result<Principal, AuthError> {
        if credential.is_empty() {
            return Err(AuthError::MissingCredential);
        }
        if credential.len() > MAX_STATIC_TOKEN_LEN {
            return Err(AuthError::InvalidCredential);
        }

        let mut matched: u64 = 0;
        let mut matched_idx: usize = 0;
        for (idx, (token, _)) in self.tokens.iter().enumerate() {
            let is_match = ct_eq_fixed_256(token, credential);
            let mask = 0usize.wrapping_sub(is_match as usize);
            matched_idx = (matched_idx & !mask) | (idx & mask);
            matched |= is_match;
        }

        if black_box(matched) == 0 {
            return Err(AuthError::InvalidCredential);
        }

        let principal = &self.tokens[matched_idx].1;
        if principal.is_expired(now_ms) {
            return Err(AuthError::Expired {
                expires_at_ms: principal.expires_at_ms.unwrap_or(0),
                now_ms,
            });
        }

        Ok(principal.clone())
    }
}

/// Optional custom ACL rule evaluated by [`PolicyAclAuthorizer`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AclRule {
    pub tenant_id: Option<String>,
    pub namespace: Option<String>,
    pub name: Option<String>,
    pub role: String,
    pub actions: Vec<Action>,
}

impl AclRule {
    pub fn new(role: impl Into<String>, actions: Vec<Action>) -> Self {
        Self {
            tenant_id: None,
            namespace: None,
            name: None,
            role: role.into(),
            actions,
        }
    }

    pub fn matches(&self, principal: &Principal, resource: &Resource, action: Action) -> bool {
        if !principal.has_role(&self.role) {
            return false;
        }
        if !self.actions.contains(&action) {
            return false;
        }
        if let Some(ref tenant) = self.tenant_id {
            if tenant != &resource.tenant_id {
                return false;
            }
        }
        if let Some(ref namespace) = self.namespace {
            if namespace != &resource.namespace {
                return false;
            }
        }
        if let Some(ref name) = self.name {
            if name != &resource.name {
                return false;
            }
        }
        true
    }
}

/// Authorizer enforcing tenant isolation, built-in role privileges, and
/// optional custom [`AclRule`] entries.
#[derive(Debug, Clone, Default)]
pub struct PolicyAclAuthorizer {
    rules: Vec<AclRule>,
}

impl PolicyAclAuthorizer {
    pub fn new() -> Self {
        Self { rules: Vec::new() }
    }

    pub fn with_rule(mut self, rule: AclRule) -> Self {
        self.add_rule(rule);
        self
    }

    pub fn add_rule(&mut self, rule: AclRule) {
        self.rules.push(rule);
    }
}

fn role_allows(role: &str, action: Action) -> bool {
    match role {
        "admin" => true,
        "ddl" => matches!(action, Action::Ddl | Action::Read | Action::Write),
        "writer" | "rw" => matches!(action, Action::Read | Action::Write),
        "reader" | "ro" => matches!(action, Action::Read),
        _ => false,
    }
}

impl Authorizer for PolicyAclAuthorizer {
    fn authorize(
        &self,
        principal: &Principal,
        resource: &Resource,
        action: Action,
    ) -> Result<(), AuthError> {
        if resource.tenant_id.is_empty() || principal.tenant_id != resource.tenant_id {
            return Err(AuthError::TenantMismatch {
                expected: resource.tenant_id.clone(),
                actual: principal.tenant_id.clone(),
            });
        }

        if principal.roles.iter().any(|r| role_allows(r, action)) {
            return Ok(());
        }

        if self
            .rules
            .iter()
            .any(|rule| rule.matches(principal, resource, action))
        {
            return Ok(());
        }

        Err(AuthError::Denied("insufficient role or missing ACL rule"))
    }
}

#[derive(Debug, Clone)]
struct CacheEntry {
    principal: Arc<Principal>,
    cached_until_ms: u64,
    generation: u64,
}

/// Single-threaded, lock-free, bounded TTL credential cache for lane threads.
///
/// Uses FIFO eviction with generation tagging so stale queue entries from
/// expiry removals cannot evict newly re-inserted credentials. Oversized
/// credentials are rejected before hashing or allocating. Principals and keys
/// are stored behind `Arc` so cache hits perform a single lookup with zero
/// `String` or `Vec` clones.
#[derive(Debug, Clone)]
pub struct LaneAuthCache {
    entries: HashMap<Arc<[u8]>, CacheEntry>,
    order: VecDeque<(Arc<[u8]>, u64)>,
    max_entries: usize,
    max_cred_len: usize,
    ttl_ms: u64,
    next_generation: u64,
}

impl LaneAuthCache {
    pub fn new(max_entries: usize, max_cred_len: usize, ttl_ms: u64) -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
            max_entries,
            max_cred_len,
            ttl_ms,
            next_generation: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn clear(&mut self) {
        self.entries.clear();
        self.order.clear();
    }

    /// Looks up a credential if present, not past its cache TTL, and not expired.
    ///
    /// Expired entries are removed on lookup. Credentials exceeding `max_cred_len`
    /// return `None` without hashing. Returns a cheap `Arc` clone on hit.
    pub fn get(&mut self, credential: &[u8], now_ms: u64) -> Option<Arc<Principal>> {
        if credential.is_empty() || credential.len() > self.max_cred_len {
            return None;
        }

        if let Some(entry) = self.entries.get(credential) {
            if now_ms < entry.cached_until_ms && !entry.principal.is_expired(now_ms) {
                return Some(Arc::clone(&entry.principal));
            }
        } else {
            return None;
        }

        self.entries.remove(credential);
        self.maybe_compact_order();
        None
    }

    /// Inserts or refreshes a cached principal for `credential`.
    pub fn insert(
        &mut self,
        credential: &[u8],
        principal: Principal,
        now_ms: u64,
    ) -> Result<Arc<Principal>, AuthError> {
        if credential.is_empty() {
            return Err(AuthError::MissingCredential);
        }
        if credential.len() > self.max_cred_len {
            return Err(AuthError::Denied("credential exceeds maximum length"));
        }
        let principal = Arc::new(principal);
        if self.max_entries == 0 {
            return Ok(principal);
        }

        let cached_until_ms = now_ms.saturating_add(self.ttl_ms);

        if let Some(entry) = self.entries.get_mut(credential) {
            entry.principal = Arc::clone(&principal);
            entry.cached_until_ms = cached_until_ms;
            return Ok(principal);
        }

        while self.entries.len() >= self.max_entries {
            let Some((oldest_key, oldest_gen)) = self.order.pop_front() else {
                break;
            };
            let matches = self
                .entries
                .get(&oldest_key)
                .is_some_and(|e| e.generation == oldest_gen);
            if matches {
                self.entries.remove(&oldest_key);
            }
        }

        let generation = self.next_generation;
        self.next_generation = self.next_generation.wrapping_add(1);

        let key: Arc<[u8]> = Arc::from(credential);
        self.order.push_back((Arc::clone(&key), generation));
        self.entries.insert(
            key,
            CacheEntry {
                principal: Arc::clone(&principal),
                cached_until_ms,
                generation,
            },
        );
        self.maybe_compact_order();
        Ok(principal)
    }

    /// Authenticates `credential` using the cache, falling back to `auth` on miss.
    pub fn authenticate_cached<A: Authenticator>(
        &mut self,
        auth: &A,
        credential: &[u8],
        now_ms: u64,
    ) -> Result<Arc<Principal>, AuthError> {
        if credential.is_empty() {
            return Err(AuthError::MissingCredential);
        }
        if credential.len() > self.max_cred_len {
            return Err(AuthError::Denied("credential exceeds maximum length"));
        }

        if let Some(principal) = self.get(credential, now_ms) {
            return Ok(principal);
        }

        let principal = auth.authenticate(credential, now_ms)?;
        self.insert(credential, principal, now_ms)
    }

    fn maybe_compact_order(&mut self) {
        let threshold = self.max_entries.saturating_mul(4).max(16);
        if self.order.len() <= threshold {
            return;
        }
        self.order.retain(|(key, generation)| {
            self.entries
                .get(key)
                .is_some_and(|entry| entry.generation == *generation)
        });
    }
}

/// FNV-1a 64-bit hash of a tenant identifier for zero-allocation hot-path checks.
#[inline]
pub fn hash_tenant_id(tenant_id: &str) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in tenant_id.as_bytes() {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

/// Bitmask representation of [`Action`] for zero-allocation session checks.
#[inline]
const fn action_bit(action: Action) -> u8 {
    match action {
        Action::Read => 1 << 0,
        Action::Write => 1 << 1,
        Action::Ddl => 1 << 2,
        Action::Admin => 1 << 3,
    }
}

/// Compact `Copy` capability token produced once per connection/session handshake.
///
/// Hot-path handlers check [`Self::allows`] using integer/bitmask operations
/// with zero heap allocations, zero locks, and zero string comparisons.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuthenticatedSession {
    action_mask: u8,
    tenant_hash: u64,
    allow_any_tenant: bool,
    expires_at_ms: Option<u64>,
}

impl AuthenticatedSession {
    /// Returns a permissive session allowing all actions and tenants (used when
    /// authentication is disabled or backed by `AllowAllAuth`).
    #[inline]
    pub const fn allow_all() -> Self {
        Self {
            action_mask: 0x0f,
            tenant_hash: 0,
            allow_any_tenant: true,
            expires_at_ms: None,
        }
    }

    /// Returns the bitmask of permitted [`Action`]s.
    #[inline]
    pub const fn action_mask(&self) -> u8 {
        self.action_mask
    }

    /// Returns the precomputed FNV-1a hash of the principal's tenant ID.
    #[inline]
    pub const fn tenant_hash(&self) -> u64 {
        self.tenant_hash
    }

    /// Returns the session expiration timestamp, if any.
    #[inline]
    pub const fn expires_at_ms(&self) -> Option<u64> {
        self.expires_at_ms
    }

    /// Checks whether this session permits `action` on `expected_tenant_hash` at `now_ms`.
    ///
    /// Runs in constant time with zero allocations, zero locks, and zero string compares.
    #[inline]
    pub fn allows(
        &self,
        action: Action,
        expected_tenant_hash: u64,
        now_ms: u64,
    ) -> Result<(), AuthError> {
        if let Some(expires_at_ms) = self.expires_at_ms {
            if now_ms >= expires_at_ms {
                return Err(AuthError::Expired {
                    expires_at_ms,
                    now_ms,
                });
            }
        }
        if !self.allow_any_tenant && self.tenant_hash != expected_tenant_hash {
            return Err(AuthError::Denied("tenant mismatch"));
        }
        if (self.action_mask & action_bit(action)) == 0 {
            return Err(AuthError::Denied("action not permitted"));
        }
        Ok(())
    }
}

/// Reusable connection/session-level auth middleware.
///
/// Calls [`Authenticator::authenticate`] and computes the allowed [`Action`]
/// bitmask **once** per connection/handshake via [`Self::authenticate_session`],
/// so subsequent requests pay only [`AuthenticatedSession::allows`].
#[derive(Clone)]
pub struct ConnectionAuthMiddleware {
    authenticator: Arc<dyn Authenticator>,
    authorizer: Arc<dyn Authorizer>,
}

impl ConnectionAuthMiddleware {
    /// Creates a new middleware wrapping the given authenticator and authorizer.
    pub fn new(authenticator: Arc<dyn Authenticator>, authorizer: Arc<dyn Authorizer>) -> Self {
        Self {
            authenticator,
            authorizer,
        }
    }

    /// Authenticates `credential` once and precomputes the allowed action mask
    /// for `tenant_id`.
    pub fn authenticate_session(
        &self,
        credential: &[u8],
        tenant_id: &str,
        now_ms: u64,
    ) -> Result<AuthenticatedSession, AuthError> {
        let principal = self.authenticator.authenticate(credential, now_ms)?;
        if principal.is_expired(now_ms) {
            return Err(AuthError::Expired {
                expires_at_ms: principal.expires_at_ms.unwrap_or(0),
                now_ms,
            });
        }
        let allow_any_tenant = principal.tenant_id == "*" || principal.tenant_id.is_empty();
        if !allow_any_tenant && principal.tenant_id != tenant_id {
            return Err(AuthError::TenantMismatch {
                expected: tenant_id.to_string(),
                actual: principal.tenant_id,
            });
        }
        let resource = Resource {
            tenant_id: tenant_id.to_string(),
            namespace: String::new(),
            name: String::new(),
        };
        let mut action_mask = 0u8;
        for action in [Action::Read, Action::Write, Action::Ddl, Action::Admin] {
            if self.authorizer.authorize(&principal, &resource, action).is_ok() {
                action_mask |= action_bit(action);
            }
        }
        Ok(AuthenticatedSession {
            action_mask,
            tenant_hash: hash_tenant_id(tenant_id),
            allow_any_tenant,
            expires_at_ms: principal.expires_at_ms,
        })
    }

    /// O(1) hot-path check against a previously authenticated session.
    #[inline]
    pub fn authorize_session(
        &self,
        session: &AuthenticatedSession,
        action: Action,
        expected_tenant_hash: u64,
        now_ms: u64,
    ) -> Result<(), AuthError> {
        session.allows(action, expected_tenant_hash, now_ms)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connection_auth_middleware_precomputes_mask_and_enforces_bounds() {
        let mut authn = StaticTokenAuth::new();
        authn.try_add_token(
            b"reader-tok".to_vec(),
            Principal {
                tenant_id: "t1".into(),
                subject_id: "u-read".into(),
                roles: vec!["reader".into()],
                expires_at_ms: Some(500),
            },
        ).expect("add token");
        let mut authz = PolicyAclAuthorizer::new();
        authz.add_rule(AclRule::new("reader", vec![Action::Read]));

        let mw = ConnectionAuthMiddleware::new(Arc::new(authn), Arc::new(authz));
        let sess = mw
            .authenticate_session(b"reader-tok", "t1", 100)
            .expect("auth should succeed");
        let t1 = hash_tenant_id("t1");
        let t2 = hash_tenant_id("t2");

        assert!(mw.authorize_session(&sess, Action::Read, t1, 100).is_ok());
        assert!(matches!(
            mw.authorize_session(&sess, Action::Write, t1, 100),
            Err(AuthError::Denied(_))
        ));
        assert!(matches!(
            mw.authorize_session(&sess, Action::Read, t2, 100),
            Err(AuthError::Denied(_))
        ));
        assert!(matches!(
            mw.authorize_session(&sess, Action::Read, t1, 500),
            Err(AuthError::Expired { .. })
        ));
        assert!(matches!(
            mw.authenticate_session(b"reader-tok", "t2", 100),
            Err(AuthError::TenantMismatch { .. })
        ));
        assert!(matches!(
            mw.authenticate_session(b"wrong", "t1", 100),
            Err(AuthError::InvalidCredential)
        ));
    }

    #[test]
    fn principal_expiry_and_roles() {
        let p = Principal {
            tenant_id: "t1".into(),
            subject_id: "u1".into(),
            roles: vec!["reader".into()],
            expires_at_ms: Some(100),
        };
        assert!(!p.is_expired(99));
        assert!(p.is_expired(100));
        assert!(p.is_expired(u64::MAX));
        assert!(p.has_role("reader"));
        assert!(!p.has_role("admin"));
    }

    #[test]
    fn auth_error_display() {
        assert!(!AuthError::MissingCredential.to_string().is_empty());
        assert!(!AuthError::InvalidCredential.to_string().is_empty());
        assert!(!AuthError::Expired {
            expires_at_ms: 10,
            now_ms: 20,
        }
        .to_string()
        .is_empty());
        assert!(!AuthError::TenantMismatch {
            expected: "a".into(),
            actual: "b".into(),
        }
        .to_string()
        .is_empty());
        assert!(!AuthError::Denied("nope").to_string().is_empty());
    }
}
