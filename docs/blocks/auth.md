# Authentication and Authorization (`morze-auth`)

`blocks/auth` provides lane-safe authentication and authorization primitives
with no external crate dependencies. Credentials are verified once during
session establishment, and the resulting `Copy` capability bitmask reduces
per-operation checks to integer comparisons.

## Description

`morze-auth` separates cold-path credential verification from hot-path
capability checks. Callers authenticate client connections during the handshake
(`shinkansen` `Frame::Hello`) or connection admission, enforce tenant isolation
and role or ACL rules without heap allocations or locks on reactor lanes, and
can select `AllowAllAuth` for credential-free local development and benchmarks.

Callers must not invoke `Authenticator::authenticate` or
`Authorizer::authorize` on every RPC in a data-plane lane hot path. Performing
authentication once per session avoids allocating `Principal` or `Resource`
strings and avoids running cryptographic verification on each operation.

### Traits

`blocks/auth/src/lib.rs` defines two core traits:

- `Authenticator` maps `(credential: &[u8], now_ms: u64)` to a `Principal`.
- `Authorizer` checks `(principal, action, resource, now_ms)`. Implementations
  should override `authorize_tenant_wide` whenever namespace-scoped or
  name-scoped rules must not be promoted into a session-wide capability
  bitmask.

### Built-in Implementations

- `StaticTokenAuth` stores an in-memory bearer token table. It pads tokens to
  `MAX_STATIC_TOKEN_LEN` (256 bytes) and scans every entry using branchless
  selection (`ct_eq_fixed_256`) so that neither token length nor mismatch
  position leaks through early exits. It rejects empty tokens, tokens longer
  than `MAX_STATIC_TOKEN_LEN`, and duplicate tokens.
- `PolicyAclAuthorizer` enforces expiration, strict tenant matching (rejecting
  empty and `"*"` wildcard tenants), the built-in roles (`admin`, `ddl`,
  `writer`/`rw`, `reader`/`ro`), and optional `AclRule` entries.
- `AllowAllAuth` is a permissive implementation intended for development and
  benchmarks. It is the only built-in authorizer that returns `true` from
  `allows_all_tenants()`.

### Session Capability Token

`ConnectionAuthMiddleware::authenticate_session` runs authentication once and
returns an `AuthenticatedSession` containing `action_mask`, `tenant_hash`,
`allow_any_tenant`, and `expires_at_ms`. `AuthenticatedSession` implements
`Copy`. Calling `allows(action, expected_tenant_hash, now_ms)` checks
expiration, compares the tenant hash (computed by `hash_tenant_id` using
per-process keyed SipHash), and tests `action_mask` in O(1) time.

### Wire Integration

In `shinkansen/src/client/session/handshake.rs`, when a session has an
`auth_token` configured, `handle_hello` checks the token carried in
`Frame::Hello` with `ct_eq` once per handshake and increments
`hello_auth_rejected` on mismatch. Subsequent `FRAME_TYPE_DATA` frames do not
parse tokens.

## Examples

```rust
use std::sync::Arc;
use morze_auth::{
    hash_tenant_id, Action, ConnectionAuthMiddleware, PolicyAclAuthorizer,
    Principal, StaticTokenAuth,
};

let authn = StaticTokenAuth::new().with_token(
    b"svc-token-secret",
    Principal {
        tenant_id: "acme".into(),
        subject_id: "worker-1".into(),
        roles: vec!["rw".into()],
        expires_at_ms: Some(10_000),
    },
);
let mw = ConnectionAuthMiddleware::new(
    Arc::new(authn),
    Arc::new(PolicyAclAuthorizer::new()),
);

// Cold path: once at connection or session establishment.
let session = mw.authenticate_session(b"svc-token-secret", "acme", 1_000)?;
let acme_hash = hash_tenant_id("acme");

// Hot path: O(1) Copy bitmask check with no heap allocations.
assert!(session.allows(Action::Read, acme_hash, 1_500).is_ok());
assert!(session.allows(Action::Write, acme_hash, 1_500).is_ok());
assert!(session.allows(Action::Admin, acme_hash, 1_500).is_err());
# Ok::<(), morze_auth::AuthError>(())
```

## Notes

- `MAX_STATIC_TOKEN_LEN` is 256 bytes. Empty or oversized tokens are rejected
  before comparison.
- `hash_tenant_id` uses two per-process `RandomState` (SipHash) instances. The
  resulting hash is stable within a single process lifetime only; callers must
  not persist it across restarts or transmit it on the wire.
- `PolicyAclAuthorizer` rejects empty (`""`) and wildcard (`"*"`) tenant IDs
  on both the principal and the target resource.
- Namespace-scoped and name-scoped `AclRule` entries are excluded from
  `authorize_tenant_wide` so that scoped grants do not escalate to tenant-wide
  session capabilities. Callers must enforce scoped rules with
  `Authorizer::authorize` against the concrete `Resource`.
- Expiration uses `now_ms >= expires_at_ms` (inclusive cutoff), so `u64::MAX`
  expires any principal with `Some(expires_at_ms)`.
- `blocks/auth/Cargo.toml` lists no external dependencies.

## See Also

[shared-blocks.md](shared-blocks.md), [http.md](http.md)
