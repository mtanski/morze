use std::sync::Arc;

use morze_auth::{
    hash_tenant_id, AclRule, Action, AllowAllAuth, AuthError, Authenticator, Authorizer,
    ConnectionAuthMiddleware, PolicyAclAuthorizer, Principal, Resource, StaticTokenAuth,
    MAX_STATIC_TOKEN_LEN,
};

fn make_principal(
    tenant: &str,
    subject: &str,
    roles: &[&str],
    expires_at_ms: Option<u64>,
) -> Principal {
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
    assert!(default_auth.allows_all_tenants());
    assert_eq!(
        default_auth.authorize(&p, Action::Admin, &Resource::new("t1", "ns", "tbl"), 0),
        Ok(())
    );

    let tenant_auth = AllowAllAuth::with_default_tenant("default-t");
    let p2 = tenant_auth.authenticate(b"ignored", 123).unwrap();
    assert_eq!(p2.tenant_id, "default-t");
    assert_eq!(
        tenant_auth.authorize(&p2, Action::Ddl, &Resource::new("other", "ns", "tbl"), 123),
        Ok(())
    );
}

#[test]
fn hash_tenant_id_correctness() {
    let h1 = hash_tenant_id("tenant-1");
    let h1_again = hash_tenant_id("tenant-1");
    let h2 = hash_tenant_id("tenant-2");
    assert_eq!(h1, h1_again);
    assert_ne!(h1, h2);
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
        )
        .with_token(
            b"tok-max-exp",
            make_principal("t1", "max", &["reader"], Some(u64::MAX)),
        );

    assert_eq!(auth.len(), 4);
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
    let oversized = vec![b'a'; MAX_STATIC_TOKEN_LEN + 1];
    assert_eq!(
        auth.authenticate(&oversized, 500),
        Err(AuthError::InvalidCredential)
    );

    // try_add_token rejects empty, oversized, and duplicate tokens.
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
    validated
        .try_add_token(b"dup-tok", make_principal("t1", "first", &["reader"], None))
        .unwrap();
    assert_eq!(
        validated.try_add_token(b"dup-tok", make_principal("t1", "second", &["admin"], None)),
        Err(AuthError::Denied("duplicate token"))
    );
    assert_eq!(validated.len(), 1);

    // Debug output must redact raw token bytes.
    let dbg = format!("{validated:?}");
    assert!(dbg.contains("<redacted>"));
    assert!(!dbg.contains("dup-tok"));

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
    assert!(auth.authenticate(b"tok-max-exp", u64::MAX - 1).is_ok());
    assert_eq!(
        auth.authenticate(b"tok-max-exp", u64::MAX),
        Err(AuthError::Expired {
            expires_at_ms: u64::MAX,
            now_ms: u64::MAX,
        })
    );
}

#[test]
#[should_panic(expected = "invalid or duplicate static token")]
fn static_token_auth_add_token_panics_on_empty() {
    let mut auth = StaticTokenAuth::new();
    auth.add_token(b"", make_principal("t1", "empty", &["reader"], None));
}

#[test]
#[should_panic(expected = "invalid or duplicate static token")]
fn static_token_auth_with_token_panics_on_duplicate() {
    let _ = StaticTokenAuth::new()
        .with_token(b"same", make_principal("t1", "a", &["reader"], None))
        .with_token(b"same", make_principal("t1", "b", &["admin"], None));
}

#[test]
fn policy_acl_tenant_isolation_expiry_and_role_matrix() {
    let authz = PolicyAclAuthorizer::new().with_rule(AclRule {
        tenant_id: Some("t1".to_string()),
        namespace: Some("analytics".to_string()),
        name: None,
        role: "analyst".to_string(),
        actions: vec![Action::Read],
    });
    assert!(!authz.allows_all_tenants());

    let res_t1 = Resource::new("t1", "db", "users");
    let res_t1_analytics = Resource::new("t1", "analytics", "events");
    let res_t2 = Resource::new("t2", "db", "users");
    let res_global = Resource::new("", "sys", "health");
    let res_star = Resource::new("*", "sys", "health");

    // Expired principal rejected directly by PolicyAclAuthorizer.
    let expired = make_principal("t1", "old-admin", &["admin"], Some(100));
    assert_eq!(
        authz.authorize(&expired, Action::Read, &res_t1, 100),
        Err(AuthError::Expired {
            expires_at_ms: 100,
            now_ms: 100,
        })
    );
    assert_eq!(
        authz.authorize(&expired, Action::Read, &res_t1, u64::MAX),
        Err(AuthError::Expired {
            expires_at_ms: 100,
            now_ms: u64::MAX,
        })
    );
    assert_eq!(authz.authorize(&expired, Action::Read, &res_t1, 99), Ok(()));

    // Tenant isolation check.
    let admin_t1 = make_principal("t1", "admin", &["admin"], None);
    assert_eq!(
        authz.authorize(&admin_t1, Action::Read, &res_t2, 0),
        Err(AuthError::TenantMismatch {
            expected: "t2".to_string(),
            actual: "t1".to_string(),
        })
    );
    // Wildcard tenant principal and resource both fail closed.
    let admin_star = make_principal("*", "admin", &["admin"], None);
    assert_eq!(
        authz.authorize(&admin_star, Action::Admin, &res_t1, 0),
        Err(AuthError::TenantMismatch {
            expected: "t1".to_string(),
            actual: "*".to_string(),
        })
    );
    assert_eq!(
        authz.authorize(&admin_star, Action::Admin, &res_star, 0),
        Err(AuthError::TenantMismatch {
            expected: "*".to_string(),
            actual: "*".to_string(),
        })
    );
    assert_eq!(
        authz.authorize(&admin_t1, Action::Admin, &res_star, 0),
        Err(AuthError::TenantMismatch {
            expected: "*".to_string(),
            actual: "t1".to_string(),
        })
    );
    // Empty resource tenant fails closed.
    assert_eq!(
        authz.authorize(&admin_t1, Action::Admin, &res_global, 0),
        Err(AuthError::TenantMismatch {
            expected: String::new(),
            actual: "t1".to_string(),
        })
    );
    let admin_empty_tenant = make_principal("", "admin", &["admin"], None);
    assert_eq!(
        authz.authorize(&admin_empty_tenant, Action::Admin, &res_global, 0),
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
        assert_eq!(authz.authorize(p, Action::Read, &res_t1, 0), Ok(()));
        assert!(matches!(
            authz.authorize(p, Action::Write, &res_t1, 0),
            Err(AuthError::Denied(_))
        ));
        assert!(matches!(
            authz.authorize(p, Action::Ddl, &res_t1, 0),
            Err(AuthError::Denied(_))
        ));
        assert!(matches!(
            authz.authorize(p, Action::Admin, &res_t1, 0),
            Err(AuthError::Denied(_))
        ));
    }

    for p in [&writer, &rw] {
        assert_eq!(authz.authorize(p, Action::Read, &res_t1, 0), Ok(()));
        assert_eq!(authz.authorize(p, Action::Write, &res_t1, 0), Ok(()));
        assert!(matches!(
            authz.authorize(p, Action::Ddl, &res_t1, 0),
            Err(AuthError::Denied(_))
        ));
        assert!(matches!(
            authz.authorize(p, Action::Admin, &res_t1, 0),
            Err(AuthError::Denied(_))
        ));
    }

    assert_eq!(authz.authorize(&ddl, Action::Read, &res_t1, 0), Ok(()));
    assert_eq!(authz.authorize(&ddl, Action::Write, &res_t1, 0), Ok(()));
    assert_eq!(authz.authorize(&ddl, Action::Ddl, &res_t1, 0), Ok(()));
    assert!(matches!(
        authz.authorize(&ddl, Action::Admin, &res_t1, 0),
        Err(AuthError::Denied(_))
    ));

    assert_eq!(authz.authorize(&admin_t1, Action::Read, &res_t1, 0), Ok(()));
    assert_eq!(authz.authorize(&admin_t1, Action::Write, &res_t1, 0), Ok(()));
    assert_eq!(authz.authorize(&admin_t1, Action::Ddl, &res_t1, 0), Ok(()));
    assert_eq!(authz.authorize(&admin_t1, Action::Admin, &res_t1, 0), Ok(()));

    for act in [Action::Read, Action::Write, Action::Ddl, Action::Admin] {
        assert!(matches!(
            authz.authorize(&unknown, act, &res_t1, 0),
            Err(AuthError::Denied(_))
        ));
    }

    // Custom ACL rule grants read on matching namespace only.
    let analyst = make_principal("t1", "a", &["analyst"], None);
    assert_eq!(
        authz.authorize(&analyst, Action::Read, &res_t1_analytics, 0),
        Ok(())
    );
    assert!(matches!(
        authz.authorize(&analyst, Action::Write, &res_t1_analytics, 0),
        Err(AuthError::Denied(_))
    ));
    assert!(matches!(
        authz.authorize(&analyst, Action::Read, &res_t1, 0),
        Err(AuthError::Denied(_))
    ));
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

    assert_eq!(authz.authorize(&auditor, Action::Read, &target, 0), Ok(()));
    assert!(matches!(
        authz.authorize(&auditor, Action::Write, &target, 0),
        Err(AuthError::Denied(_))
    ));
    assert!(matches!(
        authz.authorize(&auditor, Action::Read, &other, 0),
        Err(AuthError::Denied(_))
    ));

    let multi = make_principal("t1", "frank", &["reader", "writer"], None);
    assert_eq!(authz.authorize(&multi, Action::Read, &other, 0), Ok(()));
    assert_eq!(authz.authorize(&multi, Action::Write, &other, 0), Ok(()));
    assert!(matches!(
        authz.authorize(&multi, Action::Admin, &other, 0),
        Err(AuthError::Denied(_))
    ));
}

#[test]
fn session_capability_mask_wildcard_rejection_and_scoped_rules() {
    // Session expiring at u64::MAX fails at u64::MAX.
    let authn = StaticTokenAuth::new().with_token(
        b"tok",
        make_principal("t1", "alice", &["writer"], Some(u64::MAX)),
    );
    let mw = ConnectionAuthMiddleware::new(Arc::new(authn), Arc::new(PolicyAclAuthorizer::new()));
    let sess = mw.authenticate_session(b"tok", "t1", u64::MAX - 1).unwrap();
    let t1 = hash_tenant_id("t1");
    assert_eq!(sess.allows(Action::Read, t1, u64::MAX - 1), Ok(()));
    assert_eq!(sess.allows(Action::Write, t1, u64::MAX - 1), Ok(()));
    assert!(matches!(
        sess.allows(Action::Ddl, t1, u64::MAX - 1),
        Err(AuthError::Denied(_))
    ));
    assert_eq!(
        sess.allows(Action::Read, t1, u64::MAX),
        Err(AuthError::Expired {
            expires_at_ms: u64::MAX,
            now_ms: u64::MAX,
        })
    );
    assert_eq!(
        mw.authenticate_session(b"tok", "t1", u64::MAX),
        Err(AuthError::Expired {
            expires_at_ms: u64::MAX,
            now_ms: u64::MAX,
        })
    );

    // Wildcard tenant and empty tenant rejected by PolicyAclAuthorizer middleware.
    let wild_authn = StaticTokenAuth::new()
        .with_token(b"wild-star", make_principal("*", "svc", &["admin"], None))
        .with_token(b"wild-empty", make_principal("", "anon", &["admin"], None));
    let wild_mw = ConnectionAuthMiddleware::new(
        Arc::new(wild_authn),
        Arc::new(PolicyAclAuthorizer::new()),
    );
    assert!(matches!(
        wild_mw.authenticate_session(b"wild-star", "*", 0),
        Err(AuthError::TenantMismatch { .. })
    ));
    assert!(matches!(
        wild_mw.authenticate_session(b"wild-star", "t1", 0),
        Err(AuthError::TenantMismatch { .. })
    ));
    assert!(matches!(
        wild_mw.authenticate_session(b"wild-empty", "", 0),
        Err(AuthError::TenantMismatch { .. })
    ));
    assert!(matches!(
        wild_mw.authenticate_session(b"wild-empty", "t1", 0),
        Err(AuthError::TenantMismatch { .. })
    ));

    // Namespace/name-scoped rule (even namespace: Some("")) must NOT leak into session mask.
    let scoped_authn = StaticTokenAuth::new().with_token(
        b"scoped",
        make_principal("t1", "eve", &["scoped-role"], None),
    );
    let scoped_authz = PolicyAclAuthorizer::new().with_rule(AclRule {
        tenant_id: Some("t1".to_string()),
        namespace: Some(String::new()),
        name: None,
        role: "scoped-role".to_string(),
        actions: vec![Action::Read],
    });
    let scoped_mw =
        ConnectionAuthMiddleware::new(Arc::new(scoped_authn), Arc::new(scoped_authz));
    let scoped_sess = scoped_mw.authenticate_session(b"scoped", "t1", 0).unwrap();
    assert_eq!(scoped_sess.action_mask(), 0);
    assert!(matches!(
        scoped_sess.allows(Action::Read, hash_tenant_id("t1"), 0),
        Err(AuthError::Denied(_))
    ));

    // AllowAllAuth with empty or "*" tenant allows any tenant; concrete tenant binds.
    let all_mw = ConnectionAuthMiddleware::new(
        Arc::new(AllowAllAuth::new()),
        Arc::new(AllowAllAuth::new()),
    );
    let global_empty = all_mw.authenticate_session(b"", "", 0).unwrap();
    assert_eq!(
        global_empty.allows(Action::Admin, hash_tenant_id("t2"), 0),
        Ok(())
    );
    let global_star = all_mw.authenticate_session(b"", "*", 0).unwrap();
    assert_eq!(
        global_star.allows(Action::Admin, hash_tenant_id("t2"), 0),
        Ok(())
    );
    let bound = all_mw.authenticate_session(b"", "t1", 0).unwrap();
    assert_eq!(bound.allows(Action::Admin, hash_tenant_id("t1"), 0), Ok(()));
    assert!(matches!(
        bound.allows(Action::Admin, hash_tenant_id("t2"), 0),
        Err(AuthError::Denied("tenant mismatch"))
    ));
}

#[test]
fn connection_auth_middleware_authorize_session_and_invalid_cred() {
    let mut authn = StaticTokenAuth::new();
    authn
        .try_add_token(
            b"reader-tok".to_vec(),
            make_principal("t1", "u-read", &["reader"], Some(500)),
        )
        .expect("add token");
    let mut authz = PolicyAclAuthorizer::new();
    authz.add_rule(AclRule::new("reader", vec![Action::Read]));

    let mw = ConnectionAuthMiddleware::new(Arc::new(authn), Arc::new(authz));
    let sess = mw.authenticate_session(b"reader-tok", "t1", 100).unwrap();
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
fn auth_error_display() {
    assert!(!AuthError::MissingCredential.to_string().is_empty());
    assert!(!AuthError::InvalidCredential.to_string().is_empty());
    assert!(
        !AuthError::Expired {
            expires_at_ms: 10,
            now_ms: 20,
        }
        .to_string()
        .is_empty()
    );
    assert!(
        !AuthError::TenantMismatch {
            expected: "a".into(),
            actual: "b".into(),
        }
        .to_string()
        .is_empty()
    );
    assert!(!AuthError::Denied("nope").to_string().is_empty());
}
