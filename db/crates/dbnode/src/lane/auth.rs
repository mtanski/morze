//! Per-lane session authentication cache built on `morze_auth::ConnectionAuthMiddleware`.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use morze_auth::{
    hash_tenant_id, Action, AllowAllAuth, AuthError, AuthenticatedSession,
    ConnectionAuthMiddleware, PolicyAclAuthorizer, Principal, StaticTokenAuth,
};
use morzedb_proto::ErrorCode;

use crate::config::DbnodeConfig;

use super::MAX_PEER_SESSIONS;

struct PeerSessionEntry {
    session: AuthenticatedSession,
    generation: u64,
}

/// Per-lane session authentication cache built on `morze_auth::ConnectionAuthMiddleware`.
///
/// Authenticates once per peer via [`Self::authenticate_peer`] and serves all
/// subsequent checks via O(1) integer/bitmask operations with zero allocations.
pub struct LaneAuth {
    middleware: ConnectionAuthMiddleware,
    expected_tenant_hash: u128,
    tenant_id: String,
    sessions: HashMap<u64, PeerSessionEntry>,
    order: VecDeque<(u64, u64)>,
    max_sessions: usize,
    next_generation: u64,
}

impl LaneAuth {
    /// Build a fail-closed `LaneAuth` from [`DbnodeConfig`].
    ///
    /// Returns `Err` if neither `auth_token` nor any `auth_tenants` entry is configured.
    pub fn from_config(cfg: &DbnodeConfig) -> Result<Self, String> {
        if cfg.auth_token.is_none() && cfg.auth_tenants.is_empty() {
            return Err(
                "authentication must be configured: set auth_token or auth_tenants (or use explicit dev mode)"
                    .to_string(),
            );
        }
        let mut authn = StaticTokenAuth::new();
        if let Some(ref tok) = cfg.auth_token {
            authn
                .try_add_token(
                    tok.as_bytes().to_vec(),
                    Principal {
                        tenant_id: cfg.tenant_id.clone(),
                        subject_id: "node-token".to_string(),
                        roles: vec!["admin".to_string()],
                        expires_at_ms: None,
                    },
                )
                .map_err(|e| format!("failed to register auth_token: {e}"))?;
        }
        for entry in &cfg.auth_tenants {
            if entry.tenant_id != cfg.tenant_id {
                return Err(format!(
                    "dbnode is single-tenant: auth_tenants entry '{}' does not match tenant_id '{}'",
                    entry.tenant_id, cfg.tenant_id
                ));
            }
            let roles = roles_from_capability_mask(entry.capabilities)?;
            authn
                .try_add_token(
                    entry.token.as_bytes().to_vec(),
                    Principal {
                        tenant_id: entry.tenant_id.clone(),
                        subject_id: format!("tenant-{}", entry.tenant_id),
                        roles,
                        expires_at_ms: None,
                    },
                )
                .map_err(|e| {
                    format!(
                        "failed to register auth_tenants token for '{}': {e}",
                        entry.tenant_id
                    )
                })?;
        }
        let middleware =
            ConnectionAuthMiddleware::new(Arc::new(authn), Arc::new(PolicyAclAuthorizer::new()));
        Ok(Self::from_middleware(middleware, cfg.tenant_id.clone()))
    }

    /// Explicit opt-in permissive auth for local development and non-auth tests.
    pub fn allow_all_for_dev(tenant_id: impl Into<String>) -> Self {
        let tenant = tenant_id.into();
        let allow = Arc::new(AllowAllAuth::with_default_tenant(tenant.clone()));
        let middleware = ConnectionAuthMiddleware::new(allow.clone(), allow);
        Self::from_middleware(middleware, tenant)
    }

    /// Construct a `LaneAuth` wrapping a caller-supplied [`ConnectionAuthMiddleware`].
    pub fn from_middleware(
        middleware: ConnectionAuthMiddleware,
        tenant_id: impl Into<String>,
    ) -> Self {
        let tenant_id = tenant_id.into();
        let expected_tenant_hash = hash_tenant_id(&tenant_id);
        Self {
            middleware,
            expected_tenant_hash,
            tenant_id,
            sessions: HashMap::new(),
            order: VecDeque::new(),
            max_sessions: MAX_PEER_SESSIONS,
            next_generation: 0,
        }
    }

    pub fn tenant_id(&self) -> &str {
        &self.tenant_id
    }

    /// Authenticate a peer once during `Hello` and cache its `Copy` capability token.
    pub fn authenticate_peer(
        &mut self,
        peer_key: u64,
        token: &[u8],
        tenant_id: &str,
        now_ms: u64,
    ) -> Result<AuthenticatedSession, AuthError> {
        let session = self
            .middleware
            .authenticate_session(token, tenant_id, now_ms)?;
        // Enforce that the authenticated session targets this node's configured tenant.
        if session.tenant_hash() != self.expected_tenant_hash {
            return Err(AuthError::TenantMismatch {
                expected: self.tenant_id.clone(),
                actual: tenant_id.to_string(),
            });
        }
        self.insert_session(peer_key, session);
        Ok(session)
    }

    fn compact_order(&mut self) {
        let sessions = &self.sessions;
        self.order.retain(|(peer_key, generation)| {
            sessions
                .get(peer_key)
                .is_some_and(|entry| entry.generation == *generation)
        });
    }

    fn maybe_compact_order(&mut self) {
        let threshold = self.max_sessions.saturating_mul(2).max(16);
        if self.order.len() > threshold {
            self.compact_order();
        }
    }

    fn insert_session(&mut self, peer_key: u64, session: AuthenticatedSession) {
        let generation = self.next_generation;
        self.next_generation = self.next_generation.wrapping_add(1);
        if let Some(entry) = self.sessions.get_mut(&peer_key) {
            entry.session = session;
            entry.generation = generation;
            self.order.push_back((peer_key, generation));
            self.maybe_compact_order();
            return;
        }
        while self.sessions.len() >= self.max_sessions {
            let Some((oldest_peer, oldest_gen)) = self.order.pop_front() else {
                break;
            };
            let matches = self
                .sessions
                .get(&oldest_peer)
                .is_some_and(|e| e.generation == oldest_gen);
            if matches {
                self.sessions.remove(&oldest_peer);
            }
        }
        self.order.push_back((peer_key, generation));
        self.sessions.insert(
            peer_key,
            PeerSessionEntry {
                session,
                generation,
            },
        );
        self.maybe_compact_order();
    }

    /// O(1) per-op capability bitmask check with zero allocations and zero locks.
    #[inline]
    pub fn authorize_peer(
        &mut self,
        peer_key: u64,
        action: Action,
        now_ms: u64,
    ) -> Result<(), ErrorCode> {
        self.authorize_peer_with_expiry(peer_key, action, now_ms)
            .map(|_| ())
    }

    /// O(1) per-op capability check returning the session's expiration timestamp
    /// (if any) so callers can clamp forwarded request deadlines.
    #[inline]
    pub fn authorize_peer_with_expiry(
        &mut self,
        peer_key: u64,
        action: Action,
        now_ms: u64,
    ) -> Result<Option<u64>, ErrorCode> {
        let Some(entry) = self.sessions.get(&peer_key) else {
            return Err(ErrorCode::Unauthenticated);
        };
        let exp = entry.session.expires_at_ms();
        match entry
            .session
            .allows(action, self.expected_tenant_hash, now_ms)
        {
            Ok(()) => Ok(exp),
            Err(AuthError::Expired { .. }) => {
                self.sessions.remove(&peer_key);
                self.maybe_compact_order();
                Err(ErrorCode::Unauthenticated)
            }
            Err(_) => Err(ErrorCode::PermissionDenied),
        }
    }

    /// Evict cached session state when a peer disconnects.
    pub fn remove_peer(&mut self, peer_key: u64) {
        self.sessions.remove(&peer_key);
        self.maybe_compact_order();
    }

    /// Return current length of the internal FIFO order queue (for diagnostics/tests).
    pub fn order_len(&self) -> usize {
        self.order.len()
    }

    pub fn cached_session_count(&self) -> usize {
        self.sessions.len()
    }
}

/// Maps `TenantAuthConfig::capabilities` bitmask to `PolicyAclAuthorizer` roles.
///
/// Bits: `0x01` = reader, `0x02` = writer, `0x04` = ddl, `0x08` = admin.
/// Fail-closed: `mask == 0` and unknown bits (`mask & !0x0f != 0`) are rejected.
pub fn roles_from_capability_mask(mask: u32) -> Result<Vec<String>, String> {
    if mask == 0 {
        return Err(
            "invalid capability mask 0x0: at least one capability bit (0x01..=0x0f) must be set"
                .to_string(),
        );
    }
    if (mask & !0x0f) != 0 {
        return Err(format!(
            "invalid capability mask 0x{mask:x}: unknown bits outside 0x0f"
        ));
    }
    if (mask & (1 << 3)) != 0 {
        return Ok(vec!["admin".to_string()]);
    }
    let mut roles = Vec::new();
    if (mask & (1 << 0)) != 0 {
        roles.push("reader".to_string());
    }
    if (mask & (1 << 1)) != 0 {
        roles.push("writer".to_string());
    }
    if (mask & (1 << 2)) != 0 {
        roles.push("ddl".to_string());
    }
    Ok(roles)
}
