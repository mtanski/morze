use std::collections::BTreeMap;

use morze_lsm::LsmConfig;
use morzedb_sql::{
    parse_statement, validate_split_key_for_group, Catalog, LocalTablet, MorzeStmt, ShardStrategy,
    MIN_INLINED_TABLE_ID,
};
use morzedb_turso_lsm::memcmp::{encode_key, KeyCol, KeySpec};
use morzedb_turso_lsm::KeyLayout;

#[test]
fn split_at_50_point_correlated_oracle_and_refcounts() {
    let mut tablet = LocalTablet::new(LsmConfig {
        block_size: 4096,
        ..LsmConfig::default()
    });
    tablet
        .execute_sql(
            "CREATE TABLE GROUP app SHARD BY RANGE; \
             CREATE TABLE tenants (tenant_id INT, name TEXT, PRIMARY KEY ((tenant_id))) IN TABLE GROUP app; \
             CREATE TABLE orders (tenant_id INT, order_id INT, total INT, PRIMARY KEY ((tenant_id), order_id)) \
                 IN TABLE GROUP app INTERLEAVE IN PARENT tenants; \
             CREATE TABLE audit_logs (tenant_id INT, seq INT, msg TEXT, PRIMARY KEY ((tenant_id), seq)) \
                 IN TABLE GROUP app;",
        )
        .unwrap();

    let cf_inlined = tablet.catalog().get_table("app", "tenants").unwrap().cf_id;
    let cf_audit = tablet
        .catalog()
        .get_table("app", "audit_logs")
        .unwrap()
        .cf_id;

    let mut oracle_inlined = BTreeMap::new();
    let mut oracle_audit = BTreeMap::new();

    for t in 0..100i64 {
        let tk = tablet
            .encode_row_key("app", "tenants", &[KeyCol::Int(t)], &[])
            .unwrap();
        let tv = format!("t-{t}").into_bytes();
        tablet
            .put_row("app", "tenants", &[KeyCol::Int(t)], &[], tv.clone())
            .unwrap();
        oracle_inlined.insert(tk, tv);

        let ok = tablet
            .encode_row_key("app", "orders", &[KeyCol::Int(t)], &[KeyCol::Int(t * 10)])
            .unwrap();
        let ov = format!("o-{t}").into_bytes();
        tablet
            .put_row(
                "app",
                "orders",
                &[KeyCol::Int(t)],
                &[KeyCol::Int(t * 10)],
                ov.clone(),
            )
            .unwrap();
        oracle_inlined.insert(ok, ov);

        let ak = tablet
            .encode_row_key("app", "audit_logs", &[KeyCol::Int(t)], &[KeyCol::Int(1)])
            .unwrap();
        let av = format!("a-{t}").into_bytes();
        tablet
            .put_row(
                "app",
                "audit_logs",
                &[KeyCol::Int(t)],
                &[KeyCol::Int(1)],
                av.clone(),
            )
            .unwrap();
        oracle_audit.insert(ak, av);
    }

    tablet.flush_all().unwrap();

    let expected_inlined: Vec<(Vec<u8>, Vec<u8>)> = oracle_inlined.into_iter().collect();
    let expected_audit: Vec<(Vec<u8>, Vec<u8>)> = oracle_audit.into_iter().collect();

    for split_tenant in (2..100i64).step_by(2) {
        let split_key = tablet
            .catalog()
            .compute_partition_key("app", &[KeyCol::Int(split_tenant)])
            .unwrap();
        let (mut left, mut right, shared_chunks) = tablet.split_at(&split_key).unwrap();
        assert!(!shared_chunks.is_empty());

        for (cf_id, expected) in [(cf_inlined, &expected_inlined), (cf_audit, &expected_audit)] {
            let mut l_fwd = left.scan_cf_forward(cf_id).unwrap();
            let mut r_fwd = right.scan_cf_forward(cf_id).unwrap();
            assert!(l_fwd.iter().all(|(k, _)| k.as_slice() < split_key.as_slice()));
            assert!(r_fwd.iter().all(|(k, _)| k.as_slice() >= split_key.as_slice()));

            let mut l_rev = left.scan_cf_reverse(cf_id).unwrap();
            l_rev.reverse();
            let mut r_rev = right.scan_cf_reverse(cf_id).unwrap();
            r_rev.reverse();
            assert_eq!(l_fwd, l_rev);
            assert_eq!(r_fwd, r_rev);

            l_fwd.append(&mut r_fwd);
            assert_eq!(&l_fwd, expected);
        }
    }
}

#[test]
fn truncate_interleaved_parent_leaves_children_intact() {
    let mut tablet = LocalTablet::new(LsmConfig::default());
    tablet
        .execute_sql(
            "CREATE TABLE GROUP app SHARD BY RANGE; \
             CREATE TABLE tenants (tenant_id INT, name TEXT, PRIMARY KEY ((tenant_id))) IN TABLE GROUP app; \
             CREATE TABLE orders (tenant_id INT, order_id INT, PRIMARY KEY ((tenant_id), order_id)) \
                 IN TABLE GROUP app INTERLEAVE IN PARENT tenants;",
        )
        .unwrap();
    tablet
        .put_row("app", "tenants", &[KeyCol::Int(1)], &[], b"alice".to_vec())
        .unwrap();
    tablet
        .put_row(
            "app",
            "orders",
            &[KeyCol::Int(1)],
            &[KeyCol::Int(10)],
            b"ord-10".to_vec(),
        )
        .unwrap();
    tablet.flush_all().unwrap();

    tablet.execute_sql("TRUNCATE TABLE tenants").unwrap();
    assert!(tablet
        .scan_table("app", "tenants", &[KeyCol::Int(1)])
        .unwrap()
        .0
        .is_empty());
    let (orders, _) = tablet
        .scan_table("app", "orders", &[KeyCol::Int(1)])
        .unwrap();
    assert_eq!(orders.len(), 1);
    assert_eq!(orders[0].1, b"ord-10");
}

#[test]
fn validate_split_key_composite_range_and_local_index_rules() {
    let mut cat = Catalog::new();
    cat.create_table_group("obj_store", ShardStrategy::Range)
        .unwrap();
    cat.create_table_group("unsharded", ShardStrategy::None)
        .unwrap();

    let st = match parse_statement(
        "CREATE TABLE objects (bucket_id INT, obj_key TEXT, created_at INT, size INT, \
         PRIMARY KEY ((bucket_id), obj_key, created_at)) IN TABLE GROUP obj_store",
    )
    .unwrap()
    {
        MorzeStmt::CreateTable(s) => s,
        _ => unreachable!(),
    };
    cat.create_table(&st).unwrap();

    let part_only_key = encode_key(&[KeyCol::Int(1)], &[KeySpec::asc()]);
    let composite_key = encode_key(
        &[KeyCol::Int(1), KeyCol::Text("a/b")],
        &[KeySpec::asc(), KeySpec::asc()],
    );
    let too_long_key = encode_key(
        &[
            KeyCol::Int(1),
            KeyCol::Text("a/b"),
            KeyCol::Int(2),
            KeyCol::Int(3),
        ],
        &[],
    );

    let grp = cat.get_group("obj_store").unwrap().clone();
    let tables: Vec<_> = grp.tables.values().cloned().collect();
    assert!(validate_split_key_for_group(&grp, &tables, &part_only_key).is_ok());
    assert!(validate_split_key_for_group(&grp, &tables, &composite_key).is_ok());
    assert!(validate_split_key_for_group(&grp, &tables, &too_long_key).is_err());

    cat.add_local_index(
        "obj_store",
        "objects",
        "idx_bucket_obj_created",
        vec![
            "bucket_id".to_string(),
            "obj_key".to_string(),
            "created_at".to_string(),
        ],
    )
    .unwrap();
    let grp_ok = cat.get_group("obj_store").unwrap().clone();
    let tables_ok: Vec<_> = grp_ok.tables.values().cloned().collect();
    assert!(validate_split_key_for_group(&grp_ok, &tables_ok, &composite_key).is_ok());

    cat.add_local_index(
        "obj_store",
        "objects",
        "idx_bucket_created",
        vec!["bucket_id".to_string(), "created_at".to_string()],
    )
    .unwrap();
    let grp_bad = cat.get_group("obj_store").unwrap().clone();
    let tables_bad: Vec<_> = grp_bad.tables.values().cloned().collect();
    assert!(validate_split_key_for_group(&grp_bad, &tables_bad, &part_only_key).is_ok());
    let err = validate_split_key_for_group(&grp_bad, &tables_bad, &composite_key).unwrap_err();
    assert!(err.to_string().contains("idx_bucket_created"));

    let none_group = cat.get_group("unsharded").unwrap().clone();
    assert!(validate_split_key_for_group(&none_group, &[], &part_only_key).is_err());
}

#[test]
fn validate_split_key_never_confuses_column_bytes_with_inlined_table_id() {
    let mut cat = Catalog::new();
    cat.create_table_group("app", ShardStrategy::Range).unwrap();

    let tenants_stmt = match parse_statement(
        "CREATE TABLE tenants (tenant_id INT, name TEXT, PRIMARY KEY ((tenant_id))) IN TABLE GROUP app",
    )
    .unwrap()
    {
        MorzeStmt::CreateTable(s) => s,
        _ => unreachable!(),
    };
    let orders_stmt = match parse_statement(
        "CREATE TABLE orders (tenant_id INT, c1 INT, c2 TEXT, PRIMARY KEY ((tenant_id), c1, c2)) \
         IN TABLE GROUP app INTERLEAVE IN PARENT tenants",
    )
    .unwrap()
    {
        MorzeStmt::CreateTable(s) => s,
        _ => unreachable!(),
    };
    cat.create_table(&tenants_stmt).unwrap();
    let mut orders = cat.create_table(&orders_stmt).unwrap();
    assert!(orders.table_id >= MIN_INLINED_TABLE_ID);
    assert_eq!(orders.table_id, MIN_INLINED_TABLE_ID + 1);

    // Add a local secondary index that lacks `c1`, so any sub-partition split
    // reaching clustering column `c1` MUST be rejected.
    cat.add_local_index(
        "app",
        "orders",
        "idx_tenant_c2",
        vec!["tenant_id".to_string(), "c2".to_string()],
    )
    .unwrap();
    orders = cat.get_table("app", "orders").unwrap().clone();
    let group = cat.get_group("app").unwrap().clone();

    // Even if a clustering column starts with bytes matching a low legacy-style
    // table_id (0x0001 = NULL + NUM tag, 0x0261 = TEXT + 'a'), validator MUST
    // decode them as column bytes and reject the sub-partition split instead of
    // stripping them as a table_id.
    let mut tricky_null_num = encode_key(&[KeyCol::Int(1)], &[KeySpec::asc()]);
    tricky_null_num.extend_from_slice(&encode_key(&[KeyCol::Null, KeyCol::Text("a")], &[]));
    assert_eq!(&tricky_null_num[tricky_null_num.len() - 5..tricky_null_num.len() - 3], &[0x00, 0x02]);
    let err = validate_split_key_for_group(&group, std::slice::from_ref(&orders), &tricky_null_num)
        .expect_err("column bytes 0x00 0x02 must never be mistaken for table_id");
    assert!(err.to_string().contains("idx_tenant_c2"));

    // Unknown table_id in reserved 0x04..=0x7F range must fail explicitly.
    let mut unknown_tid = encode_key(&[KeyCol::Int(1)], &[KeySpec::asc()]);
    unknown_tid.extend_from_slice(&0x0555u16.to_be_bytes());
    let err = validate_split_key_for_group(&group, std::slice::from_ref(&orders), &unknown_tid)
        .expect_err("unknown interleaved table_id must be rejected");
    assert!(err.to_string().contains("0x0555"));
}

#[test]
fn table_meta_to_binding_inlined_and_colocated() {
    let mut cat = Catalog::new();
    cat.create_table_group("app", ShardStrategy::Range).unwrap();

    let tenants_stmt = match parse_statement(
        "CREATE TABLE tenants (tenant_id INT, name TEXT, PRIMARY KEY ((tenant_id))) IN TABLE GROUP app",
    )
    .unwrap()
    {
        MorzeStmt::CreateTable(s) => s,
        _ => unreachable!(),
    };
    let orders_stmt = match parse_statement(
        "CREATE TABLE orders (tenant_id INT, order_id INT, total INT, PRIMARY KEY ((tenant_id), order_id DESC)) \
         IN TABLE GROUP app INTERLEAVE IN PARENT tenants",
    )
    .unwrap()
    {
        MorzeStmt::CreateTable(s) => s,
        _ => unreachable!(),
    };
    let audit_stmt = match parse_statement(
        "CREATE TABLE audit_logs (tenant_id INT, seq INT, msg TEXT, PRIMARY KEY ((tenant_id), seq)) \
         IN TABLE GROUP app",
    )
    .unwrap()
    {
        MorzeStmt::CreateTable(s) => s,
        _ => unreachable!(),
    };

    let tenants = cat.create_table(&tenants_stmt).unwrap();
    let orders = cat.create_table(&orders_stmt).unwrap();
    let audit = cat.create_table(&audit_stmt).unwrap();

    let part_prefix = cat
        .compute_partition_key("app", &[KeyCol::Int(42)])
        .unwrap();

    let t_bind = tenants.to_binding(&part_prefix, false);
    assert_eq!(t_bind.table_id, 0);
    assert_eq!(t_bind.key_specs, vec![KeySpec::asc()]);
    assert_eq!(t_bind.key_layout, KeyLayout::Prefixed);

    let o_bind = orders.to_binding(&part_prefix, false);
    assert_eq!(o_bind.cf_id, tenants.cf_id);
    assert_eq!(o_bind.table_id, orders.table_id);
    assert_eq!(o_bind.table_id, MIN_INLINED_TABLE_ID + 1);
    assert_eq!(o_bind.key_specs, vec![KeySpec::asc(), KeySpec::desc()]);
    assert_eq!(
        o_bind.key_layout,
        KeyLayout::Interleaved { parent_pk_cols: 1 }
    );
    assert_eq!(o_bind.full_prefix(), part_prefix);

    let a_bind = audit.to_binding(&part_prefix, true);
    assert_ne!(a_bind.cf_id, tenants.cf_id);
    assert_eq!(a_bind.table_id, 0);
    assert!(a_bind.has_rowid);
    assert_eq!(a_bind.key_layout, KeyLayout::Prefixed);

    let group = cat.get_group("app").unwrap().clone();
    let tenants_inlined = cat.get_table("app", "tenants").unwrap().clone();
    assert!(tenants_inlined.inlined);
    let ti_bind = tenants_inlined.to_binding(&part_prefix, false);
    assert_eq!(ti_bind.table_id, MIN_INLINED_TABLE_ID);
    assert_eq!(
        ti_bind.key_layout,
        KeyLayout::Interleaved { parent_pk_cols: 1 }
    );
    let mut parent_inlined_split = cat
        .encode_row_prefix("app", "tenants", &[KeyCol::Int(42)])
        .unwrap();
    assert_eq!(
        &parent_inlined_split[part_prefix.len()..],
        &MIN_INLINED_TABLE_ID.to_be_bytes()
    );
    assert!(validate_split_key_for_group(&group, &[tenants_inlined.clone(), orders.clone()], &parent_inlined_split).is_ok());
    parent_inlined_split.extend_from_slice(&encode_key(&[KeyCol::Int(7)], &[KeySpec::asc()]));
    assert!(validate_split_key_for_group(&group, &[tenants_inlined, orders.clone()], &parent_inlined_split).is_err());

    let mut inlined_split = cat
        .encode_row_prefix("app", "orders", &[KeyCol::Int(42)])
        .unwrap();
    inlined_split.extend_from_slice(&encode_key(&[KeyCol::Int(100)], &[KeySpec::desc()]));
    assert!(validate_split_key_for_group(&group, &[orders], &inlined_split).is_ok());
}
