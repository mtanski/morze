use morze_auth::{
    ct_eq, AclRule, Action, AllowAllAuth, AuthError, Authenticator, Authorizer, LaneAuthCache,
    PolicyAclAuthorizer, Principal, Resource, StaticTokenAuth,
};

fn make_principal(tenant: &str, subject: &str, roles: &[&str], expires_at_ms: Option<u64>) -> Principal {
    Principal {
        tenant_id: tenant.to_string(),
        subject_id: subject.to_string(),
        roles: roles.iter().map(|r| (*r).to_string()).collect(),
        expires_at_ms,
    }
}

#[test]
fn allow_all_default_and_configured_tenant() {
    let default_auth = AllowAllAuth::new();
    let p = default_auth.authenticate(b"", 0).unwrap();
    assert_eq!(p.tenant_id, "");
    assert!(p.has_role("admin"));
    assert_eq!(
        default_auth.authorize(&p, &Resource::new("t1", "ns", "tbl"), Action::Admin),
        Ok(())
    );

    let tenant_auth = AllowAllAuth::with_default_tenant("default-t");
    let p2 = tenant_auth.authenticate(b"ignored", 123).unwrap();
    assert_eq!(p2.tenant_id, "default-t");
    assert_eq!(
        tenant_auth.authorize(&p2, &Resource::new("other", "ns", "tbl"), Action::Ddl),
        Ok(())
    );
}

#[test]
fn ct_eq_correctness() {
    assert!(ct_eq(b"", b""));
    assert!(ct_eq(b"secret-token", b"secret-token"));
    assert!(!ct_eq(b"secret-token", b"secret-tokeN"));
    assert!(!ct_eq(b"secret-token", b"Xecret-token"));
    assert!(!ct_eq(b"secret-token", b"secret-token-extra"));
    assert!(!ct_eq(b"short", b"longer"));
    assert!(!ct_eq(b"", b"a"));
    assert!(!ct_eq(b"a", b""));
}

#[test]
fn static_token_auth_cases() {
    let auth = StaticTokenAuth::new()
        .with_token(
            b"tok-alpha",
            make_principal("t1", "alice", &["reader"], None),
        )
        .with_token(
            b"tok-beta",
            make_principal("t2", "bob", &["writer"], Some(1_000)),
        )
        .with_token(
            b"tok-gamma",
            make_principal("t1", "carol", &["admin"], None),
        );

    assert_eq!(auth.len(), 3);
    assert!(!auth.is_empty());

    // Valid token lookup across multiple slots.
    let alice = auth.authenticate(b"tok-alpha", 500).unwrap();
    assert_eq!(alice.subject_id, "alice");
    let carol = auth.authenticate(b"tok-gamma", 500).unwrap();
    assert_eq!(carol.subject_id, "carol");

    // Empty token rejected.
    assert_eq!(
        auth.authenticate(b"", 500),
        Err(AuthError::MissingCredential)
    );

    // Wrong and tampered tokens rejected.
    assert_eq!(
        auth.authenticate(b"tok-alphb", 500),
        Err(AuthError::InvalidCredential)
    );
    assert_eq!(
        auth.authenticate(b"tok-alpha!", 500),
        Err(AuthError::InvalidCredential)
    );
    assert_eq!(
        auth.authenticate(b"unknown", 500),
        Err(AuthError::InvalidCredential)
    );

    // Oversized tokens (> MAX_STATIC_TOKEN_LEN) rejected cleanly.
    let oversized = vec![b'a'; morze_auth::MAX_STATIC_TOKEN_LEN + 1];
    assert_eq!(
        auth.authenticate(&oversized, 500),
        Err(AuthError::InvalidCredential)
    );
    let oversized_auth = StaticTokenAuth::new().with_token(
        oversized.clone(),
        make_principal("t1", "dave", &["reader"], None),
    );
    assert!(oversized_auth.is_empty());
    assert_eq!(
        oversized_auth.authenticate(&oversized, 500),
        Err(AuthError::InvalidCredential)
    );

    // try_add_token rejects empty and oversized tokens.
    let mut validated = StaticTokenAuth::new();
    assert_eq!(
        validated.try_add_token(b"", make_principal("t1", "empty", &["reader"], None)),
        Err(AuthError::MissingCredential)
    );
    assert_eq!(
        validated.try_add_token(
            oversized.clone(),
            make_principal("t1", "dave", &["reader"], None),
        ),
        Err(AuthError::InvalidCredential)
    );
    assert!(validated.is_empty());
    validated.add_token(b"", make_principal("t1", "empty", &["reader"], None));
    assert!(validated.is_empty());

    // Expiring token succeeds before expiry, fails at expiry and u64::MAX.
    assert!(auth.authenticate(b"tok-beta", 999).is_ok());
    assert_eq!(
        auth.authenticate(b"tok-beta", 1_000),
        Err(AuthError::Expired {
            expires_at_ms: 1_000,
            now_ms: 1_000,
        })
    );
    assert_eq!(
        auth.authenticate(b"tok-beta", u64::MAX),
        Err(AuthError::Expired {
            expires_at_ms: 1_000,
            now_ms: u64::MAX,
        })
    );
}

#[test]
fn policy_acl_tenant_isolation_and_role_matrix() {
    let authz = PolicyAclAuthorizer::new().with_rule(AclRule {
        tenant_id: Some("t1".to_string()),
        namespace: Some("analytics".to_string()),
        name: None,
        role: "analyst".to_string(),
        actions: vec![Action::Read],
    });

    let res_t1 = Resource::new("t1", "db", "users");
    let res_t1_analytics = Resource::new("t1", "analytics", "events");
    let res_t2 = Resource::new("t2", "db", "users");
    let res_global = Resource::new("", "sys", "health");

    // Tenant isolation check.
    let admin_t1 = make_principal("t1", "admin", &["admin"], None);
    assert_eq!(
        authz.authorize(&admin_t1, &res_t2, Action::Read),
        Err(AuthError::TenantMismatch {
            expected: "t2".to_string(),
            actual: "t1".to_string(),
        })
    );
    // Empty resource tenant fails closed.
    assert_eq!(
        authz.authorize(&admin_t1, &res_global, Action::Admin),
        Err(AuthError::TenantMismatch {
            expected: String::new(),
            actual: "t1".to_string(),
        })
    );
    let admin_empty_tenant = make_principal("", "admin", &["admin"], None);
    assert_eq!(
        authz.authorize(&admin_empty_tenant, &res_global, Action::Admin),
        Err(AuthError::TenantMismatch {
            expected: String::new(),
            actual: String::new(),
        })
    );

    // Role matrix.
    let reader = make_principal("t1", "r", &["reader"], None);
    let ro = make_principal("t1", "ro", &["ro"], None);
    let writer = make_principal("t1", "w", &["writer"], None);
    let rw = make_principal("t1", "rw", &["rw"], None);
    let ddl = make_principal("t1", "d", &["ddl"], None);
    let unknown = make_principal("t1", "u", &["guest"], None);

    for p in [&reader, &ro] {
        assert_eq!(authz.authorize(p, &res_t1, Action::Read), Ok(()));
        assert!(matches!(
            authz.authorize(p, &res_t1, Action::Write),
            Err(AuthError::Denied(_))
        ));
        assert!(matches!(
            authz.authorize(p, &res_t1, Action::Ddl),
            Err(AuthError::Denied(_))
        ));
        assert!(matches!(
            authz.authorize(p, &res_t1, Action::Admin),
            Err(AuthError::Denied(_))
        ));
    }

    for p in [&writer, &rw] {
        assert_eq!(authz.authorize(p, &res_t1, Action::Read), Ok(()));
        assert_eq!(authz.authorize(p, &res_t1, Action::Write), Ok(()));
        assert!(matches!(
            authz.authorize(p, &res_t1, Action::Ddl),
            Err(AuthError::Denied(_))
        ));
        assert!(matches!(
            authz.authorize(p, &res_t1, Action::Admin),
            Err(AuthError::Denied(_))
        ));
    }

    assert_eq!(authz.authorize(&ddl, &res_t1, Action::Read), Ok(()));
    assert_eq!(authz.authorize(&ddl, &res_t1, Action::Write), Ok(()));
    assert_eq!(authz.authorize(&ddl, &res_t1, Action::Ddl), Ok(()));
    assert!(matches!(
        authz.authorize(&ddl, &res_t1, Action::Admin),
        Err(AuthError::Denied(_))
    ));

    assert_eq!(authz.authorize(&admin_t1, &res_t1, Action::Read), Ok(()));
    assert_eq!(authz.authorize(&admin_t1, &res_t1, Action::Write), Ok(()));
    assert_eq!(authz.authorize(&admin_t1, &res_t1, Action::Ddl), Ok(()));
    assert_eq!(authz.authorize(&admin_t1, &res_t1, Action::Admin), Ok(()));

    for act in [Action::Read, Action::Write, Action::Ddl, Action::Admin] {
        assert!(matches!(
            authz.authorize(&unknown, &res_t1, act),
            Err(AuthError::Denied(_))
        ));
    }

    // Custom ACL rule grants read on matching namespace only.
    let analyst = make_principal("t1", "a", &["analyst"], None);
    assert_eq!(
        authz.authorize(&analyst, &res_t1_analytics, Action::Read),
        Ok(())
    );
    assert!(matches!(
        authz.authorize(&analyst, &res_t1_analytics, Action::Write),
        Err(AuthError::Denied(_))
    ));
    assert!(matches!(
        authz.authorize(&analyst, &res_t1, Action::Read),
        Err(AuthError::Denied(_))
    ));
}

#[test]
fn lane_auth_cache_hit_miss_expiry_eviction_and_oversized() {
    let mut cache = LaneAuthCache::new(2, 16, 100);
    let auth = StaticTokenAuth::new()
        .with_token(b"k1", make_principal("t1", "u1", &["reader"], None))
        .with_token(b"k2", make_principal("t1", "u2", &["reader"], None))
        .with_token(b"k3", make_principal("t1", "u3", &["reader"], None));

    // Miss populates cache; subsequent lookup hits.
    assert!(cache.get(b"k1", 10).is_none());
    let p1 = cache.authenticate_cached(&auth, b"k1", 10).unwrap();
    assert_eq!(p1.subject_id, "u1");
    assert_eq!(cache.len(), 1);
    assert_eq!(cache.get(b"k1", 50).unwrap().subject_id, "u1");

    // TTL expiry evicts on lookup.
    assert!(cache.get(b"k1", 110).is_none());
    assert!(cache.is_empty());

    // Bounded FIFO eviction with max_entries = 2.
    cache.authenticate_cached(&auth, b"k1", 200).unwrap();
    cache.authenticate_cached(&auth, b"k2", 200).unwrap();
    assert_eq!(cache.len(), 2);

    // Evicting oldest entry (k1) when inserting k3.
    cache.authenticate_cached(&auth, b"k3", 200).unwrap();
    assert_eq!(cache.len(), 2);
    assert!(cache.get(b"k1", 200).is_none());
    assert!(cache.get(b"k2", 200).is_some());
    assert!(cache.get(b"k3", 200).is_some());

    // Empty and oversized credentials rejected before caching.
    let huge = vec![b'x'; 17];
    assert_eq!(cache.get(&huge, 200), None);
    assert_eq!(
        cache.authenticate_cached(&auth, &huge, 200),
        Err(AuthError::Denied("credential exceeds maximum length"))
    );
    assert_eq!(
        cache.authenticate_cached(&auth, b"", 200),
        Err(AuthError::MissingCredential)
    );
    assert_eq!(cache.len(), 2);
}

#[test]
fn lane_auth_cache_generation_guard_ttl_refresh_clear_and_zero_cap() {
    let auth = StaticTokenAuth::new()
        .with_token(b"k1", make_principal("t1", "u1", &["reader"], None))
        .with_token(b"k2", make_principal("t1", "u2", &["reader"], None))
        .with_token(b"k3", make_principal("t1", "u3", &["reader"], None));

    // Generation guard: expire k1 (leaving stale gen-0 entry in order queue),
    // re-insert k1 (gen-1), insert k2 (gen-2), then insert k3.
    // The stale gen-0 entry must be skipped so k1 stays cached and is not
    // prematurely evicted in place of k2 or before capacity requires.
    let mut cache = LaneAuthCache::new(2, 16, 100);
    cache.authenticate_cached(&auth, b"k1", 0).unwrap(); // gen 0, expires at 100
    assert!(cache.get(b"k1", 100).is_none()); // removes k1 from map, stale gen-0 left in queue
    cache.authenticate_cached(&auth, b"k1", 100).unwrap(); // gen 1
    cache.authenticate_cached(&auth, b"k2", 110).unwrap(); // gen 2
    assert_eq!(cache.len(), 2);
    // Queue is [k1(gen0, stale), k1(gen1), k2(gen2)].
    // Inserting k3 pops stale k1(gen0) (skipped), then pops k1(gen1) (evicted), keeping k2 & k3.
    cache.authenticate_cached(&auth, b"k3", 120).unwrap();
    assert_eq!(cache.len(), 2);
    assert!(cache.get(b"k1", 120).is_none());
    assert!(cache.get(b"k2", 120).is_some());
    assert!(cache.get(b"k3", 120).is_some());

    // TTL refresh on existing key extends lifetime.
    cache.insert(b"k2", make_principal("t1", "u2", &["reader"], None), 180).unwrap();
    assert!(cache.get(b"k2", 250).is_some());
    assert!(cache.get(b"k3", 250).is_none());

    // clear() empties map and queue.
    cache.clear();
    assert!(cache.is_empty());
    assert_eq!(cache.len(), 0);

    // max_entries = 0 never retains entries.
    let mut zero = LaneAuthCache::new(0, 16, 100);
    let p = zero.authenticate_cached(&auth, b"k1", 0).unwrap();
    assert_eq!(p.subject_id, "u1");
    assert!(zero.is_empty());
    assert!(zero.get(b"k1", 0).is_none());
}

#[test]
fn acl_rule_with_name_and_multi_role_principal() {
    let authz = PolicyAclAuthorizer::new().with_rule(AclRule {
        tenant_id: Some("t1".to_string()),
        namespace: Some("db".to_string()),
        name: Some("audit_log".to_string()),
        role: "auditor".to_string(),
        actions: vec![Action::Read],
    });
    let auditor = make_principal("t1", "eve", &["guest", "auditor"], None);
    let target = Resource::new("t1", "db", "audit_log");
    let other = Resource::new("t1", "db", "users");

    assert_eq!(authz.authorize(&auditor, &target, Action::Read), Ok(()));
    assert!(matches!(
        authz.authorize(&auditor, &target, Action::Write),
        Err(AuthError::Denied(_))
    ));
    assert!(matches!(
        authz.authorize(&auditor, &other, Action::Read),
        Err(AuthError::Denied(_))
    ));

    // Multi-role principal gains union of role privileges.
    let multi = make_principal("t1", "frank", &["reader", "writer"], None);
    assert_eq!(authz.authorize(&multi, &other, Action::Read), Ok(()));
    assert_eq!(authz.authorize(&multi, &other, Action::Write), Ok(()));
    assert!(matches!(
        authz.authorize(&multi, &other, Action::Admin),
        Err(AuthError::Denied(_))
    ));
}
