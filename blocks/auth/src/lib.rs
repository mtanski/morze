//! Pluggable, zero-dependency, lane-safe authentication and authorization
//! primitives for Morze.

use std::collections::hash_map::RandomState;
use std::fmt;
use std::hash::{BuildHasher, Hasher};
use std::hint::black_box;
use std::sync::{Arc, OnceLock};

/// Errors returned by authenticators and authorizers.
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
        action: Action,
        resource: &Resource,
        now_ms: u64,
    ) -> Result<(), AuthError>;

    /// Evaluates tenant-wide permission for session bitmask precomputation.
    ///
    /// Namespace- and name-scoped rules must NOT be promoted to tenant-wide
    /// session permissions; callers enforcing scoped rules should invoke
    /// [`Self::authorize`] with the concrete [`Resource`].
    fn authorize_tenant_wide(
        &self,
        principal: &Principal,
        action: Action,
        tenant_id: &str,
        now_ms: u64,
    ) -> Result<(), AuthError> {
        let resource = Resource {
            tenant_id: tenant_id.to_string(),
            namespace: String::new(),
            name: String::new(),
        };
        self.authorize(principal, action, &resource, now_ms)
    }

    /// Returns `true` only for authorizers that explicitly grant cross-tenant
    /// wildcard access (such as [`AllowAllAuth`]).
    fn allows_all_tenants(&self) -> bool {
        false
    }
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
        _action: Action,
        _resource: &Resource,
        _now_ms: u64,
    ) -> Result<(), AuthError> {
        Ok(())
    }

    fn allows_all_tenants(&self) -> bool {
        true
    }
}

/// Fixed comparison window size in bytes for [`StaticTokenAuth`].
pub const MAX_STATIC_TOKEN_LEN: usize = 256;

/// Constant-iteration equality over zero-padded [`MAX_STATIC_TOKEN_LEN`]-byte buffers.
///
/// Loads all [`MAX_STATIC_TOKEN_LEN`] bytes from both buffers unconditionally
/// without branching on secret length or mismatched byte positions. Returns `1`
/// on exact match and `0` otherwise.
#[inline]
fn ct_eq_fixed_256(
    a_buf: &[u8; MAX_STATIC_TOKEN_LEN],
    a_len: usize,
    b_buf: &[u8; MAX_STATIC_TOKEN_LEN],
    b_len: usize,
) -> u64 {
    let mut diff: usize = a_len ^ b_len;
    diff |= usize::from(a_len > MAX_STATIC_TOKEN_LEN);
    diff |= usize::from(b_len > MAX_STATIC_TOKEN_LEN);

    let mut i = 0usize;
    while i < MAX_STATIC_TOKEN_LEN {
        diff |= usize::from(a_buf[i] ^ b_buf[i]);
        i += 1;
    }

    let d = black_box(diff);
    let is_nonzero = (d | d.wrapping_neg()) >> (usize::BITS - 1);
    (is_nonzero ^ 1) as u64
}

fn pad_static_token(token: &[u8]) -> Result<([u8; MAX_STATIC_TOKEN_LEN], usize), AuthError> {
    if token.is_empty() {
        return Err(AuthError::MissingCredential);
    }
    if token.len() > MAX_STATIC_TOKEN_LEN {
        return Err(AuthError::InvalidCredential);
    }
    let mut buf = [0u8; MAX_STATIC_TOKEN_LEN];
    buf[..token.len()].copy_from_slice(token);
    Ok((buf, token.len()))
}

#[derive(Clone)]
struct StaticTokenEntry {
    buf: [u8; MAX_STATIC_TOKEN_LEN],
    len: usize,
    principal: Principal,
}

/// Authenticator backed by an in-memory list of static bearer tokens.
///
/// Stores tokens in zero-padded fixed-size buffers and scans all configured
/// entries using constant-iteration comparisons and branchless index selection.
#[derive(Clone, Default)]
pub struct StaticTokenAuth {
    tokens: Vec<StaticTokenEntry>,
}

impl fmt::Debug for StaticTokenAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StaticTokenAuth")
            .field("token_count", &self.tokens.len())
            .field("tokens", &"<redacted>")
            .finish()
    }
}

impl StaticTokenAuth {
    pub fn new() -> Self {
        Self { tokens: Vec::new() }
    }

    /// Registers a static bearer token, panicking if invalid or duplicate.
    ///
    /// Use [`Self::try_add_token`] for fallible registration.
    pub fn with_token(mut self, token: impl Into<Vec<u8>>, principal: Principal) -> Self {
        self.add_token(token, principal);
        self
    }

    /// Registers a static bearer token, panicking if invalid or duplicate.
    ///
    /// Use [`Self::try_add_token`] for fallible registration.
    pub fn add_token(&mut self, token: impl Into<Vec<u8>>, principal: Principal) {
        self.try_add_token(token, principal)
            .expect("invalid or duplicate static token");
    }

    /// Validates and registers a static bearer token.
    ///
    /// Rejects empty tokens (`AuthError::MissingCredential`), tokens longer
    /// than [`MAX_STATIC_TOKEN_LEN`] (`AuthError::InvalidCredential`), and
    /// duplicate tokens (`AuthError::Denied("duplicate token")`).
    pub fn try_add_token(
        &mut self,
        token: impl Into<Vec<u8>>,
        principal: Principal,
    ) -> Result<(), AuthError> {
        let token = token.into();
        let (buf, len) = pad_static_token(&token)?;
        let mut dup: u64 = 0;
        for entry in &self.tokens {
            dup |= ct_eq_fixed_256(&entry.buf, entry.len, &buf, len);
        }
        if black_box(dup) != 0 {
            return Err(AuthError::Denied("duplicate token"));
        }
        self.tokens.push(StaticTokenEntry {
            buf,
            len,
            principal,
        });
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
        let (cred_buf, cred_len) = pad_static_token(credential)?;

        let mut matched: u64 = 0;
        let mut matched_idx: usize = 0;
        for (idx, entry) in self.tokens.iter().enumerate() {
            let is_match = ct_eq_fixed_256(&entry.buf, entry.len, &cred_buf, cred_len);
            let mask = 0usize.wrapping_sub(is_match as usize);
            matched_idx = (matched_idx & !mask) | (idx & mask);
            matched |= is_match;
        }

        if black_box(matched) == 0 {
            return Err(AuthError::InvalidCredential);
        }

        let principal = &self.tokens[matched_idx].principal;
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

    /// Returns `true` if this rule applies tenant-wide (no namespace or name scope).
    pub fn is_tenant_wide(&self) -> bool {
        self.namespace.is_none() && self.name.is_none()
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

/// Authorizer enforcing expiry, strict tenant isolation (rejecting empty and
/// wildcard `"*"` tenant IDs), built-in role privileges, and custom [`AclRule`]s.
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

    fn authorize_inner(
        &self,
        principal: &Principal,
        action: Action,
        resource: &Resource,
        now_ms: u64,
        tenant_wide_only: bool,
    ) -> Result<(), AuthError> {
        if principal.is_expired(now_ms) {
            return Err(AuthError::Expired {
                expires_at_ms: principal.expires_at_ms.unwrap_or(0),
                now_ms,
            });
        }

        if resource.tenant_id.is_empty()
            || resource.tenant_id == "*"
            || principal.tenant_id.is_empty()
            || principal.tenant_id == "*"
            || principal.tenant_id != resource.tenant_id
        {
            return Err(AuthError::TenantMismatch {
                expected: resource.tenant_id.clone(),
                actual: principal.tenant_id.clone(),
            });
        }

        if principal.roles.iter().any(|r| role_allows(r, action)) {
            return Ok(());
        }

        if self.rules.iter().any(|rule| {
            (!tenant_wide_only || rule.is_tenant_wide()) && rule.matches(principal, resource, action)
        }) {
            return Ok(());
        }

        Err(AuthError::Denied("insufficient role or missing ACL rule"))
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
        action: Action,
        resource: &Resource,
        now_ms: u64,
    ) -> Result<(), AuthError> {
        self.authorize_inner(principal, action, resource, now_ms, false)
    }

    fn authorize_tenant_wide(
        &self,
        principal: &Principal,
        action: Action,
        tenant_id: &str,
        now_ms: u64,
    ) -> Result<(), AuthError> {
        let resource = Resource {
            tenant_id: tenant_id.to_string(),
            namespace: String::new(),
            name: String::new(),
        };
        self.authorize_inner(principal, action, &resource, now_ms, true)
    }
}

static TENANT_HASHERS: OnceLock<(RandomState, RandomState)> = OnceLock::new();

/// Keyed 128-bit hash of a tenant identifier for zero-allocation hot-path checks.
///
/// Uses two independent per-process `RandomState` (SipHash) instances so digests
/// cannot be precomputed for offline collision attacks while remaining stable
/// for the lifetime of the process.
#[inline]
pub fn hash_tenant_id(tenant_id: &str) -> u128 {
    let (s0, s1) = TENANT_HASHERS.get_or_init(|| (RandomState::new(), RandomState::new()));
    let bytes = tenant_id.as_bytes();
    let mut h0 = s0.build_hasher();
    h0.write(bytes);
    let mut h1 = s1.build_hasher();
    h1.write(bytes);
    u128::from(h0.finish()) | (u128::from(h1.finish()) << 64)
}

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
/// Hot-path handlers check [`Self::allows`] using O(1) integer/bitmask operations
/// with zero heap allocations, zero locks, and zero string comparisons.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuthenticatedSession {
    action_mask: u8,
    tenant_hash: u128,
    allow_any_tenant: bool,
    expires_at_ms: Option<u64>,
}

impl AuthenticatedSession {
    /// Returns the bitmask of permitted [`Action`]s.
    #[inline]
    pub const fn action_mask(&self) -> u8 {
        self.action_mask
    }

    /// Returns the precomputed keyed 128-bit digest of the session tenant ID.
    #[inline]
    pub const fn tenant_hash(&self) -> u128 {
        self.tenant_hash
    }

    /// Returns the session expiration timestamp, if any.
    #[inline]
    pub const fn expires_at_ms(&self) -> Option<u64> {
        self.expires_at_ms
    }

    /// O(1) bitmask check for whether this session permits `action` on
    /// `expected_tenant_hash` at `now_ms`.
    ///
    /// Performs zero allocations, zero locks, and zero string comparisons.
    #[inline]
    pub fn allows(
        &self,
        action: Action,
        expected_tenant_hash: u128,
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
/// Calls [`Authenticator::authenticate`] and computes the allowed tenant-wide
/// [`Action`] bitmask once per connection/handshake via [`Self::authenticate_session`],
/// so subsequent requests pay only [`AuthenticatedSession::allows`].
#[derive(Clone)]
pub struct ConnectionAuthMiddleware {
    authenticator: Arc<dyn Authenticator>,
    authorizer: Arc<dyn Authorizer>,
}

impl ConnectionAuthMiddleware {
    /// Creates a new middleware wrapping the given authenticator and authorizer.
    pub fn new(authenticator: Arc<dyn Authenticator>, authorizer: Arc<dyn Authorizer>) -> Self {
        let _ = hash_tenant_id("");
        Self {
            authenticator,
            authorizer,
        }
    }

    /// Authenticates `credential` once and precomputes the allowed tenant-wide
    /// action bitmask for `tenant_id`.
    ///
    /// Wildcard or empty tenants are rejected unless the configured [`Authorizer`]
    /// explicitly returns `true` from [`Authorizer::allows_all_tenants`].
    /// Namespace- and name-scoped [`AclRule`]s are intentionally excluded from
    /// the session-wide bitmask and require per-resource [`Authorizer::authorize`].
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
        let is_all_tenant_authz = self.authorizer.allows_all_tenants();
        let principal_wildcard = principal.tenant_id == "*" || principal.tenant_id.is_empty();
        let tenant_wildcard = tenant_id.is_empty() || tenant_id == "*";
        if (tenant_wildcard || principal_wildcard) && !is_all_tenant_authz {
            return Err(AuthError::TenantMismatch {
                expected: tenant_id.to_string(),
                actual: principal.tenant_id,
            });
        }
        if !principal_wildcard && principal.tenant_id != tenant_id {
            return Err(AuthError::TenantMismatch {
                expected: tenant_id.to_string(),
                actual: principal.tenant_id,
            });
        }
        let allow_any_tenant = is_all_tenant_authz && principal_wildcard && tenant_wildcard;
        let mut action_mask = 0u8;
        for action in [Action::Read, Action::Write, Action::Ddl, Action::Admin] {
            if self
                .authorizer
                .authorize_tenant_wide(&principal, action, tenant_id, now_ms)
                .is_ok()
            {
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
        expected_tenant_hash: u128,
        now_ms: u64,
    ) -> Result<(), AuthError> {
        session.allows(action, expected_tenant_hash, now_ms)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
