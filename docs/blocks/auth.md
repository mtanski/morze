# Authentication and Authorization (`morze-auth`)

`blocks/auth` provides zero-dependency, lane-safe authentication and
authorization primitives. Its hot-path contract is simple: verify credentials
once at session setup, cache a `Copy` capability bitmask, and enforce per-op
checks with integer comparisons only.

## 1. When to use

- Authenticating client connections during handshake (`shinkansen`
  `Frame::Hello`) or connection admission.
- Enforcing tenant isolation and role/ACL checks without heap allocations or
  locks on reactor lanes.
- Running credential-free local dev and benchmarks via `AllowAllAuth`.

Do **not** call `Authenticator::authenticate` or `Authorizer::authorize` on
every RPC on a data-plane lane hot path.

## 2. Why This (and Not X)

- **Session-level `Frame::Hello` + `Copy` bitmask vs per-RPC signed envelopes /
  per-op JWT checks:** Per-op signatures, base64 parsing, or string matching
  burn CPU and allocate `Principal`/`Resource` strings on every microsecond-scale
  storage RPC. Authenticating once at handshake and caching an
  `AuthenticatedSession` reduces per-op enforcement to a bitmask test, an expiry
  check, and a 128-bit tenant-hash compare.
- **Zero dependencies vs heavyweight auth crates:** `blocks/auth/Cargo.toml` has
  no external dependencies, keeping compile times low and auditing trivial.
- **Constant-iteration fixed-window comparison vs early-exit byte compare:**
  `StaticTokenAuth` pads tokens to `MAX_STATIC_TOKEN_LEN` (256 bytes) and scans
  every entry using branchless selection so token length and mismatch position
  do not leak through early exits.

## 3. Core concepts

- **Traits (`blocks/auth/src/lib.rs`)**:
  - `Authenticator`: maps `(credential: &[u8], now_ms: u64)` to a `Principal`.
  - `Authorizer`: checks `(principal, action, resource, now_ms)`. Override
    `authorize_tenant_wide` when namespace- or name-scoped rules must not be
    promoted into a session-wide bitmask.
- **Built-in implementations**:
  - `StaticTokenAuth`: in-memory bearer token table with fixed 256-byte
    constant-iteration comparison (`ct_eq_fixed_256`). Rejects empty tokens,
    tokens longer than `MAX_STATIC_TOKEN_LEN`, and duplicates.
  - `PolicyAclAuthorizer`: enforces expiry, strict tenant matching (rejects
    empty and `"*"` wildcard tenants), built-in roles (`admin`, `ddl`,
    `writer`/`rw`, `reader`/`ro`), and optional `AclRule`s.
  - `AllowAllAuth`: permissive implementation for dev and benchmarks; the only
    built-in authorizer returning `true` from `allows_all_tenants()`.
- **Session capability token**:
  - `ConnectionAuthMiddleware::authenticate_session` runs auth once and returns
    `AuthenticatedSession { action_mask, tenant_hash, allow_any_tenant,
    expires_at_ms }`.
  - `AuthenticatedSession` is `Copy`; `allows(action, expected_tenant_hash,
    now_ms)` checks expiry, tenant hash (via per-process keyed SipHash from
    `hash_tenant_id`), and `action_mask` in O(1).
- **Wire integration (`shinkansen/src/client/session/handshake.rs`)**:
  When a session has an `auth_token` configured, `handle_hello` checks the
  token carried in `Frame::Hello` with `ct_eq` once per handshake and increments
  `hello_auth_rejected` on mismatch. Subsequent `FRAME_TYPE_DATA` traffic pays
  zero per-op token parsing.

## 4. Minimal Rust example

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

// Cold path: once at connection/session establishment.
let session = mw.authenticate_session(b"svc-token-secret", "acme", 1_000)?;
let acme_hash = hash_tenant_id("acme");

// Hot path: O(1) Copy bitmask check, zero allocations.
assert!(session.allows(Action::Read, acme_hash, 1_500).is_ok());
assert!(session.allows(Action::Write, acme_hash, 1_500).is_ok());
assert!(session.allows(Action::Admin, acme_hash, 1_500).is_err());
# Ok::<(), morze_auth::AuthError>(())
```

## 5. Key invariants & limits

- `MAX_STATIC_TOKEN_LEN = 256` bytes; empty or oversized tokens are rejected
  before matching.
- `hash_tenant_id` uses two per-process `RandomState` (SipHash) instances:
  stable within one process lifetime, not suitable for persisting across
  restarts or sending on the wire.
- `PolicyAclAuthorizer` rejects empty (`""`) and wildcard (`"*"`) tenant IDs
  on both the principal and the target resource.
- Namespace- and name-scoped `AclRule`s are excluded from
  `authorize_tenant_wide` so scoped grants never escalate to tenant-wide
  session capabilities; enforce them with `Authorizer::authorize` on the
  concrete `Resource`.
- Expiry uses `now_ms >= expires_at_ms` (inclusive cutoff), so skewed clocks at
  `u64::MAX` expire any principal with `Some(expires_at_ms)`.
