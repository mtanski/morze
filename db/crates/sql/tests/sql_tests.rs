use morze_lsm::{LsmConfig, SstBlock, SstFooter, SstIndex, SST_FOOTER_SIZE};
use morzedb_sql::{
    morze_next_prefix, parse_statement, parse_statements, Catalog, ExecResult, LocalTablet,
    MorzeStmt, ShardStrategy, TablePlacement, MIN_INLINED_TABLE_ID,
};
use morzedb_turso_lsm::memcmp::KeyCol;
use morzedb_turso_lsm::SstChunkStore;
use turso_core::Value;

#[test]
fn ddl_parser_extensions_and_passthrough() {
    let g = parse_statement("CREATE TABLE GROUP app_group SHARD BY HASH").unwrap();
    assert!(matches!(
        g,
        MorzeStmt::CreateTableGroup(ref st) if st.name == "app_group" && st.strategy == ShardStrategy::Hash
    ));

    let g_range = parse_statement("CREATE TABLE GROUP kv_group SHARD BY RANGE").unwrap();
    assert!(matches!(
        g_range,
        MorzeStmt::CreateTableGroup(ref st) if st.name == "kv_group" && st.strategy == ShardStrategy::Range
    ));

    let g_none = parse_statement("CREATE TABLE GROUP config_group SHARD BY NONE").unwrap();
    assert!(matches!(
        g_none,
        MorzeStmt::CreateTableGroup(ref st) if st.name == "config_group" && st.strategy == ShardStrategy::None
    ));

    let ct = parse_statement(
        "CREATE TABLE orders (tenant_id INT, region TEXT, order_id INT, total INT, \
         PRIMARY KEY ((tenant_id, region), order_id DESC)) \
         IN TABLE GROUP app_group INTERLEAVE IN PARENT tenants",
    )
    .unwrap();
    match ct {
        MorzeStmt::CreateTable(st) => {
            assert_eq!(st.name, "orders");
            assert_eq!(st.partition_cols, vec!["tenant_id", "region"]);
            assert_eq!(st.clustering_cols, vec![("order_id".to_string(), true)]);
            assert_eq!(st.table_group.as_deref(), Some("app_group"));
            assert_eq!(st.interleave_parent.as_deref(), Some("tenants"));
            assert!(st
                .normalized_sqlite_ddl
                .contains("PRIMARY KEY (tenant_id, region, order_id DESC)"));
            assert!(!st.normalized_sqlite_ddl.contains("IN TABLE GROUP"));
            assert!(!st.normalized_sqlite_ddl.contains("INTERLEAVE IN PARENT"));
            assert!(!st.normalized_sqlite_ddl.contains("(("));
        }
        other => panic!("expected CreateTable, got {other:?}"),
    }

    let sp1 = parse_statement("SPLIT AT (100, 'us') ON app_group").unwrap();
    assert!(matches!(
        sp1,
        MorzeStmt::SplitAt(ref st) if st.target.as_deref() == Some("app_group") && st.split_keys == vec!["100", "'us'"]
    ));

    let sp2 = parse_statement("ALTER TABLE GROUP kv_group SPLIT AT (500)").unwrap();
    assert!(matches!(
        sp2,
        MorzeStmt::SplitAt(ref st) if st.target.as_deref() == Some("kv_group") && st.split_keys == vec!["500"]
    ));

    assert!(matches!(
        parse_statement("DROP TABLE IF EXISTS audit_logs").unwrap(),
        MorzeStmt::DropTable(ref st) if st.name == "audit_logs" && st.if_exists
    ));
    assert!(matches!(
        parse_statement("TRUNCATE TABLE audit_logs").unwrap(),
        MorzeStmt::TruncateTable(ref st) if st.name == "audit_logs"
    ));
    assert!(matches!(
        parse_statement("COMPACT SHARD 42 REWRITE CLAMPED").unwrap(),
        MorzeStmt::CompactShard(ref st) if st.shard_id == 42 && st.rewrite_clamped
    ));

    let multi = parse_statements(
        "CREATE TABLE GROUP g SHARD BY RANGE; \
         CREATE TABLE tenants (tenant_id INT, name TEXT, PRIMARY KEY ((tenant_id))) IN TABLE GROUP g; \
         SELECT * FROM tenants;",
    )
    .unwrap();
    assert_eq!(multi.len(), 3);
}

#[test]
fn catalog_validation_and_prefix_rules() {
    let mut cat = Catalog::new();
    cat.create_table_group("g_hash", ShardStrategy::Hash).unwrap();
    cat.create_table_group("g_range", ShardStrategy::Range).unwrap();
    cat.create_table_group("config_group", ShardStrategy::None).unwrap();

    let tenants_stmt = match parse_statement(
        "CREATE TABLE tenants (tenant_id INT, name TEXT, PRIMARY KEY ((tenant_id))) IN TABLE GROUP g_hash",
    )
    .unwrap()
    {
        MorzeStmt::CreateTable(s) => s,
        _ => unreachable!(),
    };
    let tenants_meta = cat.create_table(&tenants_stmt).unwrap();
    assert_eq!(tenants_meta.cf_id, 1);
    assert_eq!(tenants_meta.table_id, MIN_INLINED_TABLE_ID);

    let orders_stmt = match parse_statement(
        "CREATE TABLE orders (tenant_id INT, order_id INT, total INT, PRIMARY KEY ((tenant_id), order_id DESC)) \
         IN TABLE GROUP g_hash INTERLEAVE IN PARENT tenants",
    )
    .unwrap()
    {
        MorzeStmt::CreateTable(s) => s,
        _ => unreachable!(),
    };
    let orders_meta = cat.create_table(&orders_stmt).unwrap();
    assert_eq!(orders_meta.cf_id, tenants_meta.cf_id);
    assert_eq!(orders_meta.table_id, MIN_INLINED_TABLE_ID + 1);
    assert!(matches!(
        orders_meta.placement,
        TablePlacement::Inlined { cf_id: 1, table_id, .. } if table_id == MIN_INLINED_TABLE_ID + 1
    ));

    let audit_stmt = match parse_statement(
        "CREATE TABLE audit_logs (tenant_id INT, ts INT, msg TEXT, PRIMARY KEY ((tenant_id), ts)) \
         IN TABLE GROUP g_hash",
    )
    .unwrap()
    {
        MorzeStmt::CreateTable(s) => s,
        _ => unreachable!(),
    };
    let audit_meta = cat.create_table(&audit_stmt).unwrap();
    assert_ne!(audit_meta.cf_id, tenants_meta.cf_id);
    assert!(matches!(audit_meta.placement, TablePlacement::ColocatedCf { .. }));

    let pk_hash = cat
        .compute_partition_key("g_hash", &[KeyCol::Int(7)])
        .unwrap();
    let kv_stmt = match parse_statement(
        "CREATE TABLE kv_range (k INT, v TEXT, PRIMARY KEY ((k))) IN TABLE GROUP g_range",
    )
    .unwrap()
    {
        MorzeStmt::CreateTable(s) => s,
        _ => unreachable!(),
    };
    cat.create_table(&kv_stmt).unwrap();
    let pk_range = cat
        .compute_partition_key("g_range", &[KeyCol::Int(7)])
        .unwrap();
    assert_eq!(pk_hash.len(), pk_range.len() + 8);

    let tenants_pref = cat
        .encode_row_prefix("g_hash", "tenants", &[KeyCol::Int(7)])
        .unwrap();
    let orders_pref = cat
        .encode_row_prefix("g_hash", "orders", &[KeyCol::Int(7)])
        .unwrap();
    let audit_pref = cat
        .encode_row_prefix("g_hash", "audit_logs", &[KeyCol::Int(7)])
        .unwrap();
    assert_eq!(&tenants_pref[pk_hash.len()..], &MIN_INLINED_TABLE_ID.to_be_bytes());
    assert_eq!(
        &orders_pref[pk_hash.len()..],
        &(MIN_INLINED_TABLE_ID + 1).to_be_bytes()
    );
    assert_eq!(audit_pref.len(), pk_hash.len());

    let bad_type = match parse_statement(
        "CREATE TABLE bad_child (tenant_id TEXT, id INT, PRIMARY KEY ((tenant_id), id)) \
         IN TABLE GROUP g_hash INTERLEAVE IN PARENT tenants",
    )
    .unwrap()
    {
        MorzeStmt::CreateTable(s) => s,
        _ => unreachable!(),
    };
    assert!(cat.create_table(&bad_type).is_err());
    assert!(cat.drop_table("g_hash", "tenants").is_err());

    for name in ["cfg_a", "cfg_b", "cfg_c"] {
        let st = match parse_statement(&format!(
            "CREATE TABLE {name} (k TEXT, v TEXT, PRIMARY KEY ((k))) IN TABLE GROUP config_group"
        ))
        .unwrap()
        {
            MorzeStmt::CreateTable(s) => s,
            _ => unreachable!(),
        };
        cat.create_table(&st).unwrap();
    }
    let cfg_cfs = [
        cat.get_table("config_group", "cfg_a").unwrap().cf_id,
        cat.get_table("config_group", "cfg_b").unwrap().cf_id,
        cat.get_table("config_group", "cfg_c").unwrap().cf_id,
    ];
    assert_ne!(cfg_cfs[0], cfg_cfs[1]);
    assert_ne!(cfg_cfs[1], cfg_cfs[2]);
}

#[test]
fn interleave_parent_child_grandchild_in_single_sst_block() {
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
             CREATE TABLE line_items (tenant_id INT, order_id INT, item_id INT, sku TEXT, \
                 PRIMARY KEY ((tenant_id), order_id, item_id)) \
                 IN TABLE GROUP app INTERLEAVE IN PARENT orders;",
        )
        .unwrap();

    tablet
        .put_row("app", "tenants", &[KeyCol::Int(10)], &[], b"acme".to_vec())
        .unwrap();
    tablet
        .put_row(
            "app",
            "orders",
            &[KeyCol::Int(10)],
            &[KeyCol::Int(100)],
            b"ord-100".to_vec(),
        )
        .unwrap();
    tablet
        .put_row(
            "app",
            "line_items",
            &[KeyCol::Int(10)],
            &[KeyCol::Int(100), KeyCol::Int(1)],
            b"sku-alpha".to_vec(),
        )
        .unwrap();

    let cf_id = tablet.catalog().get_table("app", "tenants").unwrap().cf_id;
    let meta = tablet.flush_cf(cf_id).unwrap().expect("flushed sst");
    let sst_bytes = tablet
        .store()
        .get_range(meta.chunk_id_128(), 0, meta.size_bytes as u32)
        .unwrap();
    let footer = SstFooter::decode(&sst_bytes[sst_bytes.len() - SST_FOOTER_SIZE..]).unwrap();
    let idx = SstIndex::decode(
        &sst_bytes[footer.index_off as usize..(footer.index_off + footer.index_len as u64) as usize],
    )
    .unwrap();
    assert_eq!(idx.entries().len(), 1);
    let entry = &idx.entries()[0];
    let block = SstBlock::decode(
        &sst_bytes[entry.offset as usize..(entry.offset + entry.len as u64) as usize],
    )
    .unwrap();
    let entries = block.to_entries();
    let vals: Vec<&[u8]> = entries
        .iter()
        .map(|(_, v)| match v {
            morze_lsm::ValueEntry::Put(b) => b.as_slice(),
            morze_lsm::ValueEntry::Tombstone => panic!("unexpected tombstone"),
        })
        .collect();
    assert_eq!(vals, vec![b"acme".as_slice(), b"ord-100", b"sku-alpha"]);
}

#[test]
fn uninlined_multi_cf_zero_block_mixing() {
    let mut tablet = LocalTablet::new(LsmConfig::default());
    tablet
        .execute_sql(
            "CREATE TABLE GROUP app SHARD BY RANGE; \
             CREATE TABLE tenants (tenant_id INT, name TEXT, PRIMARY KEY ((tenant_id))) IN TABLE GROUP app; \
             CREATE TABLE audit_logs (tenant_id INT, seq INT, msg TEXT, PRIMARY KEY ((tenant_id), seq)) IN TABLE GROUP app;",
        )
        .unwrap();
    let tenants_cf = tablet.catalog().get_table("app", "tenants").unwrap().cf_id;
    let audit_cf = tablet.catalog().get_table("app", "audit_logs").unwrap().cf_id;
    assert_ne!(tenants_cf, audit_cf);

    for t in 1..=10i64 {
        tablet
            .put_row("app", "tenants", &[KeyCol::Int(t)], &[], format!("tenant-{t}").into_bytes())
            .unwrap();
        tablet
            .put_row(
                "app",
                "audit_logs",
                &[KeyCol::Int(t)],
                &[KeyCol::Int(1)],
                format!("audit-{t}").into_bytes(),
            )
            .unwrap();
    }
    tablet.flush_cf(tenants_cf).unwrap().expect("tenants sst");
    tablet.flush_cf(audit_cf).unwrap().expect("audit sst");

    let (rows, _) = tablet.scan_table("app", "tenants", &[KeyCol::Int(5)]).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1, b"tenant-5");

    for lvl in tablet.lsm().manifest().cf_levels(audit_cf).unwrap() {
        for m in lvl {
            assert!(tablet.lsm().block_cache().peek((m.sst_id, 0)).is_none());
        }
    }
}

#[test]
fn skip_scan_o_k_log_n_seek_count() {
    let mut tablet = LocalTablet::new(LsmConfig {
        block_size: 4096,
        ..LsmConfig::default()
    });
    tablet
        .execute_sql(
            "CREATE TABLE GROUP kv_g SHARD BY RANGE; \
             CREATE TABLE kv_range (prefix INT, suffix INT, val TEXT, PRIMARY KEY ((prefix), suffix)) \
                 IN TABLE GROUP kv_g;",
        )
        .unwrap();
    let cf_id = tablet.catalog().get_table("kv_g", "kv_range").unwrap().cf_id;
    let num_prefixes = 20u32;
    let per_prefix = 500u32;
    let mut expected_prefixes = Vec::new();
    for p in 0..num_prefixes {
        let p_bytes = p.to_be_bytes();
        expected_prefixes.push(p_bytes.to_vec());
        for s in 0..per_prefix {
            let mut key = Vec::with_capacity(8);
            key.extend_from_slice(&p_bytes);
            key.extend_from_slice(&s.to_be_bytes());
            tablet
                .lsm_mut()
                .put_cf(cf_id, key, vec![b'x'; 24], (p * per_prefix + s + 1) as u64);
        }
    }
    tablet.flush_cf(cf_id).unwrap().expect("flushed kv_range");

    let (found, seeks) = tablet.skip_scan_prefixes(cf_id, 4, &[], 100).unwrap();
    assert_eq!(found, expected_prefixes);
    assert!(seeks <= (num_prefixes as usize) * 2 + 2);
}

#[test]
fn drop_table_o1_cf_drop_preserves_other_tables() {
    let mut tablet = LocalTablet::new(LsmConfig::default());
    tablet
        .execute_sql(
            "CREATE TABLE GROUP app SHARD BY RANGE; \
             CREATE TABLE tenants (tenant_id INT, name TEXT, PRIMARY KEY ((tenant_id))) IN TABLE GROUP app; \
             CREATE TABLE orders (tenant_id INT, order_id INT, PRIMARY KEY ((tenant_id), order_id)) \
                 IN TABLE GROUP app INTERLEAVE IN PARENT tenants; \
             CREATE TABLE audit_logs (tenant_id INT, seq INT, msg TEXT, PRIMARY KEY ((tenant_id), seq)) \
                 IN TABLE GROUP app;",
        )
        .unwrap();
    tablet
        .put_row("app", "tenants", &[KeyCol::Int(1)], &[], b"alice".to_vec())
        .unwrap();
    tablet
        .put_row("app", "orders", &[KeyCol::Int(1)], &[KeyCol::Int(10)], b"ord-10".to_vec())
        .unwrap();
    tablet
        .put_row("app", "audit_logs", &[KeyCol::Int(1)], &[KeyCol::Int(1)], b"evt-1".to_vec())
        .unwrap();
    let audit_cf = tablet.catalog().get_table("app", "audit_logs").unwrap().cf_id;
    let audit_sst = tablet.flush_cf(audit_cf).unwrap().expect("audit sst");
    tablet.flush_all().unwrap();

    let reclaimed = tablet.drop_table("app", "audit_logs").unwrap();
    assert_eq!(reclaimed, vec![audit_sst.chunk_id_128()]);
    assert!(tablet.catalog().get_table("app", "audit_logs").is_none());
    assert_eq!(tablet.scan_table("app", "tenants", &[KeyCol::Int(1)]).unwrap().0[0].1, b"alice");
    assert_eq!(tablet.scan_table("app", "orders", &[KeyCol::Int(1)]).unwrap().0[0].1, b"ord-10");
}

#[test]
fn udfs_and_end_to_end_sql_execution() {
    assert_eq!(morze_next_prefix(b""), None);
    assert_eq!(morze_next_prefix(b"\xff"), None);
    assert_eq!(morze_next_prefix(b"\x01\xff"), Some(vec![0x02]));

    let mut tablet = LocalTablet::new(LsmConfig::default());
    let results = tablet
        .execute_sql(
            "CREATE TABLE GROUP app SHARD BY RANGE; \
             CREATE TABLE tenants (tenant_id INT, name TEXT, PRIMARY KEY ((tenant_id))) IN TABLE GROUP app; \
             INSERT INTO tenants VALUES (1, 'alpha'), (2, 'beta'); \
             SELECT tenant_id, name FROM tenants ORDER BY tenant_id;",
        )
        .unwrap();
    assert_eq!(results.len(), 4);
    match &results[3] {
        ExecResult::Rows(rows) => {
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0][0], Value::from_i64(1));
            assert_eq!(rows[1][0], Value::from_i64(2));
        }
        other => panic!("expected Rows, got {other:?}"),
    }
}

#[test]
fn sticky_inlined_flag_and_non_empty_parent_guard() {
    let mut tablet = LocalTablet::new(LsmConfig::default());
    tablet
        .execute_sql(
            "CREATE TABLE GROUP app SHARD BY RANGE; \
             CREATE TABLE tenants (tenant_id INT, name TEXT, PRIMARY KEY ((tenant_id))) IN TABLE GROUP app;",
        )
        .unwrap();
    let part = tablet
        .catalog()
        .compute_partition_key("app", &[KeyCol::Int(1)])
        .unwrap();
    assert!(!tablet.catalog().get_table("app", "tenants").unwrap().inlined);
    assert_eq!(
        tablet
            .catalog()
            .get_table("app", "tenants")
            .unwrap()
            .to_binding(&part, false)
            .table_id,
        0
    );

    // Non-empty unprefixed parent must reject attaching a child without mutating catalog.
    tablet
        .put_row("app", "tenants", &[KeyCol::Int(1)], &[], b"alice".to_vec())
        .unwrap();
    let err = tablet
        .execute_sql(
            "CREATE TABLE orders (tenant_id INT, order_id INT, PRIMARY KEY ((tenant_id), order_id)) \
             IN TABLE GROUP app INTERLEAVE IN PARENT tenants;",
        )
        .unwrap_err();
    assert!(err.to_string().contains("non-empty"));
    assert!(tablet.catalog().get_table("app", "orders").is_none());
    assert!(!tablet.catalog().get_table("app", "tenants").unwrap().inlined);

    // Empty parent allows attaching a child and permanently latches `inlined = true`.
    tablet.execute_sql("TRUNCATE TABLE tenants").unwrap();
    tablet
        .execute_sql(
            "CREATE TABLE orders (tenant_id INT, order_id INT, PRIMARY KEY ((tenant_id), order_id)) \
             IN TABLE GROUP app INTERLEAVE IN PARENT tenants;",
        )
        .unwrap();
    assert!(tablet.catalog().get_table("app", "tenants").unwrap().inlined);
    assert_eq!(
        tablet
            .catalog()
            .get_table("app", "tenants")
            .unwrap()
            .to_binding(&part, false)
            .table_id,
        MIN_INLINED_TABLE_ID
    );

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

    // Dropping the last child deletes its orphaned rows and keeps parent rows visible with sticky `inlined`.
    tablet.execute_sql("DROP TABLE orders").unwrap();
    assert!(tablet.catalog().get_table("app", "orders").is_none());
    assert!(tablet.catalog().get_table("app", "tenants").unwrap().inlined);
    assert_eq!(
        tablet
            .catalog()
            .get_table("app", "tenants")
            .unwrap()
            .to_binding(&part, false)
            .table_id,
        MIN_INLINED_TABLE_ID
    );
    let (rows, _) = tablet.scan_table("app", "tenants", &[KeyCol::Int(1)]).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1, b"alice");
    let cf_id = tablet.catalog().get_table("app", "tenants").unwrap().cf_id;
    let all_rows = tablet.scan_cf_forward(cf_id).unwrap();
    assert_eq!(all_rows.len(), 1, "orphaned child rows must be deleted");
}

#[test]
fn sql_comments_values_and_returning_route_to_rows() {
    let mut tablet = LocalTablet::new(LsmConfig::default());
    let results = tablet
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, label TEXT); \
             INSERT INTO items VALUES (1, 'one') RETURNING id, label; \
             -- leading line comment\nSELECT id, label FROM items; \
             /* block comment */ VALUES (10, 'ten'); \
             WITH v AS (VALUES (20, 'twenty')) SELECT * FROM v;",
        )
        .unwrap();
    assert_eq!(results.len(), 5);
    match &results[1] {
        ExecResult::Rows(rows) => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0][0], Value::from_i64(1));
        }
        other => panic!("expected RETURNING Rows, got {other:?}"),
    }
    match &results[2] {
        ExecResult::Rows(rows) => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0][0], Value::from_i64(1));
        }
        other => panic!("expected SELECT Rows, got {other:?}"),
    }
    match &results[3] {
        ExecResult::Rows(rows) => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0][0], Value::from_i64(10));
        }
        other => panic!("expected VALUES Rows, got {other:?}"),
    }
    match &results[4] {
        ExecResult::Rows(rows) => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0][0], Value::from_i64(20));
        }
        other => panic!("expected parenthesized VALUES Rows, got {other:?}"),
    }
}

#[test]
fn ddl_parser_quoted_schema_constraint_options_and_collate() {
    let st = match parse_statement(
        "CREATE TABLE [main].[user items] (\
             \"a\"\"b\" INT, \
             [region] TEXT, \
             seq INT, \
             CONSTRAINT pk_items PRIMARY KEY ((\"a\"\"b\", [region] COLLATE NOCASE), seq COLLATE BINARY DESC)\
         ) WITHOUT ROWID, STRICT",
    )
    .unwrap()
    {
        MorzeStmt::CreateTable(s) => s,
        other => panic!("expected CreateTable, got {other:?}"),
    };
    assert_eq!(st.name, "user items");
    assert_eq!(st.columns[0].0, "a\"b");
    assert_eq!(st.columns[1].0, "region");
    assert_eq!(st.partition_cols, vec!["a\"b", "region"]);
    assert_eq!(st.clustering_cols, vec![("seq".to_string(), true)]);
    assert!(st.normalized_sqlite_ddl.contains("CONSTRAINT pk_items PRIMARY KEY"));
    assert!(st.normalized_sqlite_ddl.contains("COLLATE NOCASE"));
    assert!(st.normalized_sqlite_ddl.contains("COLLATE BINARY DESC"));
    assert!(st.normalized_sqlite_ddl.ends_with("WITHOUT ROWID, STRICT"));

    assert!(matches!(
        parse_statement("DROP TABLE [main].[user items]").unwrap(),
        MorzeStmt::DropTable(ref dt) if dt.name == "user items"
    ));
    assert!(matches!(
        parse_statement("TRUNCATE TABLE main.\"user items\"").unwrap(),
        MorzeStmt::TruncateTable(ref tt) if tt.name == "user items"
    ));
    assert!(parse_statement("CREATE TABLE \"foo] (id INT)").is_err());
    assert!(parse_statement("CREATE TABLE t (id INT) STRICT,").is_err());
    assert!(parse_statement("CREATE TABLE t (id INT) WITHOUT ROWID STRICT").is_err());
    assert!(parse_statement("CREATE TABLE t (a INT, PRIMARY KEY ((a),))").is_err());
    assert!(parse_statement("CREATE TABLE t (a INT, b INT, PRIMARY KEY ((a DESC), b))").is_err());
}

#[test]
fn catalog_standalone_group_cleanup_duplicate_index_and_type_bounds() {
    let mut cat = Catalog::new();
    let standalone = match parse_statement("CREATE TABLE solo (k VARCHAR(16) PRIMARY KEY)").unwrap()
    {
        MorzeStmt::CreateTable(s) => s,
        _ => unreachable!(),
    };
    cat.create_table(&standalone).unwrap();
    assert!(cat.get_group("solo").is_some());
    assert!(cat.add_local_index("solo", "solo", "idx_k", vec!["k".to_string()]).is_ok());
    assert!(cat.add_local_index("solo", "solo", "idx_k", vec!["k".to_string()]).is_err());

    let child_bad = match parse_statement(
        "CREATE TABLE solo_bad (k CHAR_BLOB, id INT, PRIMARY KEY ((k), id)) INTERLEAVE IN PARENT solo",
    )
    .unwrap()
    {
        MorzeStmt::CreateTable(s) => s,
        _ => unreachable!(),
    };
    assert!(cat.create_table(&child_bad).is_err());

    let child_ok = match parse_statement(
        "CREATE TABLE solo_ok (k CHAR(8), id INT, PRIMARY KEY ((k), id)) INTERLEAVE IN PARENT solo",
    )
    .unwrap()
    {
        MorzeStmt::CreateTable(s) => s,
        _ => unreachable!(),
    };
    cat.create_table(&child_ok).unwrap();
    cat.drop_table("solo", "solo_ok").unwrap();
    cat.drop_table("solo", "solo").unwrap();
    assert!(cat.get_group("solo").is_none());
    cat.create_table_group("solo", ShardStrategy::Hash).unwrap();
}

#[test]
fn strict_column_type_parsing_and_ddl_validation() {
    use morzedb_sql::parse_strict_column_type;
    use morzedb_turso_lsm::ColumnType;

    // Valid aliases map to canonical strict storage classes.
    assert_eq!(parse_strict_column_type("BIGINT").unwrap(), ColumnType::Int);
    assert_eq!(parse_strict_column_type("boolean").unwrap(), ColumnType::Int);
    assert_eq!(parse_strict_column_type("TIMESTAMP").unwrap(), ColumnType::Int);
    assert_eq!(parse_strict_column_type("DOUBLE").unwrap(), ColumnType::Real);
    assert_eq!(
        parse_strict_column_type("DOUBLE PRECISION").unwrap(),
        ColumnType::Real
    );
    assert_eq!(
        parse_strict_column_type("VARCHAR(64)").unwrap(),
        ColumnType::Text
    );
    assert_eq!(parse_strict_column_type("BYTES").unwrap(), ColumnType::Blob);
    assert_eq!(
        parse_strict_column_type("VARBINARY(16)").unwrap(),
        ColumnType::Blob
    );

    // Untyped, ANY, and unknown types fail closed.
    assert!(parse_strict_column_type("").is_err());
    assert!(parse_strict_column_type("   ").is_err());
    assert!(parse_strict_column_type("ANY").is_err());
    assert!(parse_strict_column_type("JSONB").is_err());

    let mut cat = Catalog::new();
    let untyped = match parse_statement("CREATE TABLE bad_untyped (id INT, x)").unwrap() {
        MorzeStmt::CreateTable(s) => s,
        _ => unreachable!(),
    };
    assert!(cat.create_table(&untyped).is_err());

    let any_col = match parse_statement("CREATE TABLE bad_any (id INT, x ANY)").unwrap() {
        MorzeStmt::CreateTable(s) => s,
        _ => unreachable!(),
    };
    assert!(cat.create_table(&any_col).is_err());

    let good = match parse_statement(
        "CREATE TABLE typed (id BIGINT PRIMARY KEY, name VARCHAR(64), active BOOLEAN, score DOUBLE, ts TIMESTAMP, raw BYTES)",
    )
    .unwrap()
    {
        MorzeStmt::CreateTable(s) => s,
        _ => unreachable!(),
    };
    let meta = cat.create_table(&good).unwrap();
    assert_eq!(
        meta.strict_col_types,
        vec![
            ColumnType::Int,
            ColumnType::Text,
            ColumnType::Int,
            ColumnType::Real,
            ColumnType::Int,
            ColumnType::Blob,
        ]
    );
    let binding = meta.to_binding(&[], false);
    assert_eq!(binding.col_types, meta.strict_col_types);
}
