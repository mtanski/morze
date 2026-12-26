use std::collections::BTreeMap;

use morze_lsm::{LsmConfig, SstBlock, SstFooter, SstIndex, SST_FOOTER_SIZE};
use morzedb_sql::{
    morze_next_prefix, morze_u128_cmp, morze_u128_cmp_be, morze_u128_cmp_le, morze_xxh3,
    parse_statement, parse_statements, validate_split_key_for_group, Catalog, ExecResult,
    LocalTablet, MorzeStmt, ShardStrategy, TablePlacement,
};
use morzedb_turso_lsm::memcmp::{encode_key, KeyCol, KeySpec};
use morzedb_turso_lsm::SstChunkStore;
use turso_core::Value;

#[test]
fn ddl_parser_extensions_and_passthrough() {
    // CREATE TABLE GROUP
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

    // CREATE TABLE with composite partition + clustering PK rewrite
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

    // Trailing PRIMARY KEY ((...), ...) syntax
    let ct_trail = parse_statement(
        "CREATE TABLE line_items (tenant_id INT, order_id INT, item_id INT, qty INT) \
         PRIMARY KEY ((tenant_id), order_id, item_id) \
         IN TABLE GROUP app_group INTERLEAVE IN PARENT orders",
    )
    .unwrap();
    match ct_trail {
        MorzeStmt::CreateTable(st) => {
            assert_eq!(st.partition_cols, vec!["tenant_id"]);
            assert_eq!(
                st.clustering_cols,
                vec![("order_id".to_string(), false), ("item_id".to_string(), false)]
            );
            assert!(st
                .normalized_sqlite_ddl
                .contains("PRIMARY KEY (tenant_id, order_id, item_id)"));
        }
        other => panic!("expected CreateTable, got {other:?}"),
    }

    // SPLIT AT both forms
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

    // DROP TABLE / TRUNCATE TABLE / COMPACT SHARD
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

    // Standard SQL passthrough
    let sel = parse_statement("SELECT id, name FROM tenants WHERE id = 1").unwrap();
    assert!(matches!(sel, MorzeStmt::Sql(_)));

    // Multi-statement parse
    let multi = parse_statements(
        "CREATE TABLE GROUP g SHARD BY RANGE; \
         CREATE TABLE tenants (tenant_id INT, name TEXT, PRIMARY KEY ((tenant_id))) IN TABLE GROUP g; \
         SELECT * FROM tenants;",
    )
    .unwrap();
    assert_eq!(multi.len(), 3);

    // Invalid DDL error cases
    assert!(parse_statement("CREATE TABLE GROUP").is_err());
    assert!(parse_statement("CREATE TABLE GROUP g SHARD BY INVALID").is_err());
    assert!(parse_statement("SPLIT AT ()").is_err());
    assert!(parse_statement("COMPACT SHARD not_a_number").is_err());
    assert!(parse_statement("CREATE TABLE t (a INT) IN TABLE GROUP").is_err());
    assert!(parse_statement("ALTER TABLE GROUP g DROP TABLE t").is_err());
    assert!(parse_statement("SELECT FROM WHERE").is_err());
}

#[test]
fn catalog_validation_and_prefix_rules() {
    let mut cat = Catalog::new();
    cat.create_table_group("g_hash", ShardStrategy::Hash)
        .unwrap();
    cat.create_table_group("g_range", ShardStrategy::Range)
        .unwrap();
    cat.create_table_group("config_group", ShardStrategy::None)
        .unwrap();

    // Parent in g_hash
    let tenants_stmt = match parse_statement(
        "CREATE TABLE tenants (tenant_id INT, name TEXT, PRIMARY KEY ((tenant_id))) IN TABLE GROUP g_hash",
    )
    .unwrap()
    {
        MorzeStmt::CreateTable(s) => s,
        _ => unreachable!(),
    };
    let tenants_meta = cat.create_table(&tenants_stmt).unwrap();
    assert_eq!(tenants_meta.cf_id, 0);
    assert_eq!(tenants_meta.table_id, 0x0001);

    // Child interleaved in tenants shares cf_id and gets monotonic table_id 0x0002
    let orders_stmt = match parse_statement(
        "CREATE TABLE orders (tenant_id INT, order_id INT, amount INT, PRIMARY KEY ((tenant_id), order_id)) \
         IN TABLE GROUP g_hash INTERLEAVE IN PARENT tenants",
    )
    .unwrap()
    {
        MorzeStmt::CreateTable(s) => s,
        _ => unreachable!(),
    };
    let orders_meta = cat.create_table(&orders_stmt).unwrap();
    assert_eq!(orders_meta.cf_id, tenants_meta.cf_id);
    assert_eq!(orders_meta.table_id, 0x0002);
    assert!(matches!(
        orders_meta.placement,
        TablePlacement::Inlined { cf_id: 0, table_id: 0x0002, .. }
    ));

    // Un-inlined table in same group gets a fresh cf_id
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

    // HASH prepends 8-byte hash; RANGE omits it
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

    // Row prefix: inlined CF includes 2B BE table_id; un-inlined CF omits it
    let tenants_pref = cat
        .encode_row_prefix("g_hash", "tenants", &[KeyCol::Int(7)])
        .unwrap();
    let orders_pref = cat
        .encode_row_prefix("g_hash", "orders", &[KeyCol::Int(7)])
        .unwrap();
    let audit_pref = cat
        .encode_row_prefix("g_hash", "audit_logs", &[KeyCol::Int(7)])
        .unwrap();
    assert_eq!(tenants_pref.len(), pk_hash.len() + 2);
    assert_eq!(orders_pref.len(), pk_hash.len() + 2);
    assert_eq!(audit_pref.len(), pk_hash.len());
    assert_eq!(&tenants_pref[pk_hash.len()..], &0x0001u16.to_be_bytes());
    assert_eq!(&orders_pref[pk_hash.len()..], &0x0002u16.to_be_bytes());

    // Type mismatch on interleave fails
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

    // Cannot drop parent while child is interleaved
    assert!(cat.drop_table("g_hash", "tenants").is_err());

    // SHARD BY NONE allows multiple tables in separate CFs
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

    // Read raw SST chunk and decode its index and data block directly.
    let sst_bytes = tablet
        .store()
        .get_range(meta.chunk_id_128(), 0, meta.size_bytes as u32)
        .unwrap();
    let footer = SstFooter::decode(&sst_bytes[sst_bytes.len() - SST_FOOTER_SIZE..]).unwrap();
    let idx = SstIndex::decode(
        &sst_bytes[footer.index_off as usize..(footer.index_off + footer.index_len as u64) as usize],
    )
    .unwrap();
    assert_eq!(idx.entries().len(), 1, "all 3 rows must share one SST block");

    let entry = &idx.entries()[0];
    let block = SstBlock::decode(
        &sst_bytes[entry.offset as usize..(entry.offset + entry.len as u64) as usize],
    )
    .unwrap();
    let entries = block.to_entries();
    assert_eq!(entries.len(), 3);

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
    let audit_cf = tablet
        .catalog()
        .get_table("app", "audit_logs")
        .unwrap()
        .cf_id;
    assert_eq!(tenants_cf, 0);
    assert_eq!(audit_cf, 1);

    for t in 1..=10i64 {
        tablet
            .put_row(
                "app",
                "tenants",
                &[KeyCol::Int(t)],
                &[],
                format!("tenant-{t}").into_bytes(),
            )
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

    let t_meta = tablet.flush_cf(tenants_cf).unwrap().expect("tenants sst");
    let a_meta = tablet.flush_cf(audit_cf).unwrap().expect("audit sst");
    assert_ne!(t_meta.sst_id, a_meta.sst_id);
    assert_ne!(t_meta.chunk_id_128(), a_meta.chunk_id_128());

    // Scanning tenants must never load or cache audit_logs SST blocks.
    let (rows, _) = tablet
        .scan_table("app", "tenants", &[KeyCol::Int(5)])
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1, b"tenant-5");

    let cache = tablet.lsm().block_cache();
    assert!(
        !cache.is_empty(),
        "expected tenants block to be cached"
    );
    let mut cached_audit = false;
    for lvl in tablet.lsm().manifest().cf_levels(audit_cf).unwrap() {
        for m in lvl {
            if tablet.lsm().block_cache().peek((m.sst_id, 0)).is_some() {
                cached_audit = true;
            }
        }
    }
    assert!(!cached_audit, "scanning tenants must not touch audit_logs SSTs");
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
    let per_prefix = 500u32; // 10,000 total keys

    let mut expected_prefixes = Vec::new();
    for p in 0..num_prefixes {
        let p_bytes = p.to_be_bytes();
        expected_prefixes.push(p_bytes.to_vec());
        for s in 0..per_prefix {
            let mut key = Vec::with_capacity(8);
            key.extend_from_slice(&p_bytes);
            key.extend_from_slice(&s.to_be_bytes());
            tablet.lsm_mut().put_cf(cf_id, key, vec![b'x'; 24], (p * per_prefix + s + 1) as u64);
        }
    }
    tablet.flush_cf(cf_id).unwrap().expect("flushed kv_range");

    let (found, seeks) = tablet.skip_scan_prefixes(cf_id, 4, &[], 100).unwrap();
    assert_eq!(found, expected_prefixes);
    assert!(
        seeks <= (num_prefixes as usize) * 2 + 2,
        "skip scan performed too many seeks: {seeks} for K={num_prefixes} prefixes and N=10000 keys"
    );
}

#[test]
fn interleaved_sibling_skip_avoids_reading_children() {
    let mut tablet = LocalTablet::new(LsmConfig::default());
    tablet
        .execute_sql(
            "CREATE TABLE GROUP app SHARD BY RANGE; \
             CREATE TABLE tenants (tenant_id INT, name TEXT, PRIMARY KEY ((tenant_id))) IN TABLE GROUP app; \
             CREATE TABLE orders (tenant_id INT, order_id INT, payload TEXT, PRIMARY KEY ((tenant_id), order_id)) \
                 IN TABLE GROUP app INTERLEAVE IN PARENT tenants; \
             CREATE TABLE line_items (tenant_id INT, order_id INT, item_id INT, payload TEXT, \
                 PRIMARY KEY ((tenant_id), order_id, item_id)) \
                 IN TABLE GROUP app INTERLEAVE IN PARENT orders;",
        )
        .unwrap();

    tablet
        .put_row("app", "tenants", &[KeyCol::Int(1)], &[], b"tenant-1".to_vec())
        .unwrap();
    for i in 0..500i64 {
        tablet
            .put_row(
                "app",
                "orders",
                &[KeyCol::Int(1)],
                &[KeyCol::Int(i)],
                b"order-row".to_vec(),
            )
            .unwrap();
        tablet
            .put_row(
                "app",
                "line_items",
                &[KeyCol::Int(1)],
                &[KeyCol::Int(i), KeyCol::Int(1)],
                b"item-row".to_vec(),
            )
            .unwrap();
    }
    tablet.flush_all().unwrap();

    let (rows, seeks) = tablet
        .scan_table("app", "tenants", &[KeyCol::Int(1)])
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1, b"tenant-1");
    assert!(
        seeks <= 5,
        "interleaved sibling skip should take <= 5 seeks, got {seeks}"
    );
}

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

    // Test 50 distinct split points directly against the full dataset.
    for split_tenant in (2..100i64).step_by(2) {
        let split_key = tablet
            .catalog()
            .compute_partition_key("app", &[KeyCol::Int(split_tenant)])
            .unwrap();
        let (mut left, mut right, shared_chunks) = tablet.split_at(&split_key).unwrap();
        assert!(
            !shared_chunks.is_empty(),
            "split at tenant {split_tenant} should share spanning SSTs"
        );

        // Verify both CFs forward and reverse: exact partition, 0 lost, 0 duplicates.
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

    // Nested split + refcount 2 -> 1 -> 0 verification on a fresh tablet.
    let mut nested = LocalTablet::new(LsmConfig {
        block_size: 4096,
        ..LsmConfig::default()
    });
    nested
        .execute_sql(
            "CREATE TABLE GROUP app SHARD BY RANGE; \
             CREATE TABLE tenants (tenant_id INT, name TEXT, PRIMARY KEY ((tenant_id))) IN TABLE GROUP app; \
             CREATE TABLE audit_logs (tenant_id INT, seq INT, msg TEXT, PRIMARY KEY ((tenant_id), seq)) \
                 IN TABLE GROUP app;",
        )
        .unwrap();
    for t in 0..30i64 {
        nested
            .put_row(
                "app",
                "tenants",
                &[KeyCol::Int(t)],
                &[],
                format!("t-{t}").into_bytes(),
            )
            .unwrap();
        nested
            .put_row(
                "app",
                "audit_logs",
                &[KeyCol::Int(t)],
                &[KeyCol::Int(1)],
                format!("a-{t}").into_bytes(),
            )
            .unwrap();
    }
    let audit_meta = nested
        .flush_cf(nested.catalog().get_table("app", "audit_logs").unwrap().cf_id)
        .unwrap()
        .unwrap();
    nested.flush_all().unwrap();
    let audit_chunk = audit_meta.chunk_id_128();

    let sk1 = nested
        .catalog()
        .compute_partition_key("app", &[KeyCol::Int(15)])
        .unwrap();
    let (mut l1, mut r1, shared1) = nested.split_at(&sk1).unwrap();
    assert!(shared1.contains(&audit_chunk));
    assert_eq!(l1.shared_refcount(audit_chunk), 2);

    // Dropping audit_logs on left decrements 2 -> 1 (not yet reclaimable).
    let reclaimed_l = l1.drop_table("app", "audit_logs").unwrap();
    assert!(!reclaimed_l.contains(&audit_chunk));
    assert_eq!(r1.shared_refcount(audit_chunk), 1);

    // Dropping audit_logs on right decrements 1 -> 0 (now reclaimable!).
    let reclaimed_r = r1.drop_table("app", "audit_logs").unwrap();
    assert!(reclaimed_r.contains(&audit_chunk));
    assert_eq!(r1.shared_refcount(audit_chunk), 0);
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
        .put_row(
            "app",
            "orders",
            &[KeyCol::Int(1)],
            &[KeyCol::Int(10)],
            b"ord-10".to_vec(),
        )
        .unwrap();
    tablet
        .put_row(
            "app",
            "audit_logs",
            &[KeyCol::Int(1)],
            &[KeyCol::Int(1)],
            b"evt-1".to_vec(),
        )
        .unwrap();
    let audit_cf = tablet
        .catalog()
        .get_table("app", "audit_logs")
        .unwrap()
        .cf_id;
    let audit_sst = tablet.flush_cf(audit_cf).unwrap().expect("audit sst");
    tablet.flush_all().unwrap();

    let reclaimed = tablet.drop_table("app", "audit_logs").unwrap();
    assert_eq!(reclaimed, vec![audit_sst.chunk_id_128()]);
    assert!(tablet.catalog().get_table("app", "audit_logs").is_none());

    // tenants and orders remain completely intact
    let (t_rows, _) = tablet
        .scan_table("app", "tenants", &[KeyCol::Int(1)])
        .unwrap();
    assert_eq!(t_rows.len(), 1);
    assert_eq!(t_rows[0].1, b"alice");
    let (o_rows, _) = tablet
        .scan_table("app", "orders", &[KeyCol::Int(1)])
        .unwrap();
    assert_eq!(o_rows.len(), 1);
    assert_eq!(o_rows[0].1, b"ord-10");
}

#[test]
fn udfs_behavior() {
    // morze_next_prefix
    assert_eq!(morze_next_prefix(b""), None);
    assert_eq!(morze_next_prefix(b"\xff"), None);
    assert_eq!(morze_next_prefix(b"\xff\xff\xff"), None);
    assert_eq!(morze_next_prefix(b"\x01\x02"), Some(vec![0x01, 0x03]));
    assert_eq!(morze_next_prefix(b"\x01\xff"), Some(vec![0x02]));
    assert_eq!(morze_next_prefix(b"\x00\xfe\xff"), Some(vec![0x00, 0xff]));

    // morze_u128_cmp across 256-carry boundary
    let a: u128 = 255;
    let b: u128 = 256;
    assert_eq!(morze_u128_cmp(&a.to_le_bytes(), &b.to_le_bytes()), -1);
    assert_eq!(morze_u128_cmp(&b.to_le_bytes(), &a.to_le_bytes()), 1);
    assert_eq!(morze_u128_cmp(&b.to_le_bytes(), &b.to_le_bytes()), 0);
    assert_eq!(morze_u128_cmp_le(&a.to_le_bytes(), &b.to_le_bytes()), -1);
    assert_eq!(morze_u128_cmp_be(&a.to_be_bytes(), &b.to_be_bytes()), -1);
    assert_eq!(morze_u128_cmp_be(&u128::MAX.to_be_bytes(), &0u128.to_be_bytes()), 1);

    // morze_xxh3 determinism
    let h1 = morze_xxh3(b"morzedb-partition-key");
    let h2 = morze_xxh3(b"morzedb-partition-key");
    let h3 = morze_xxh3(b"morzedb-partition-kez");
    assert_eq!(h1, h2);
    assert_ne!(h1, h3);
}

#[test]
fn execute_sql_end_to_end_via_morze_db_local() {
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
fn split_at_sibling_flushes_do_not_collide_chunk_ids() {
    let mut tablet = LocalTablet::new(LsmConfig::default());
    tablet
        .execute_sql(
            "CREATE TABLE GROUP app SHARD BY RANGE; \
             CREATE TABLE kv (k INT, v TEXT, PRIMARY KEY ((k))) IN TABLE GROUP app;",
        )
        .unwrap();
    let cf_id = tablet.catalog().get_table("app", "kv").unwrap().cf_id;
    tablet
        .put_row("app", "kv", &[KeyCol::Int(1)], &[], b"v1".to_vec())
        .unwrap();
    tablet
        .put_row("app", "kv", &[KeyCol::Int(100)], &[], b"v100".to_vec())
        .unwrap();

    let split_key = tablet
        .catalog()
        .compute_partition_key("app", &[KeyCol::Int(50)])
        .unwrap();
    let (mut left, mut right, _) = tablet.split_at(&split_key).unwrap();

    left.put_row("app", "kv", &[KeyCol::Int(2)], &[], b"left-v2".to_vec())
        .unwrap();
    right
        .put_row("app", "kv", &[KeyCol::Int(101)], &[], b"right-v101".to_vec())
        .unwrap();

    let left_meta = left.flush_cf(cf_id).unwrap().expect("left flushed");
    let right_meta = right.flush_cf(cf_id).unwrap().expect("right flushed");
    assert_ne!(
        left_meta.chunk_id_128(),
        right_meta.chunk_id_128(),
        "split siblings must not collide on chunk_id"
    );

    let left_rows = left.scan_cf_forward(cf_id).unwrap();
    let right_rows = right.scan_cf_forward(cf_id).unwrap();
    assert!(left_rows.iter().any(|(_, v)| v == b"left-v2"));
    assert!(right_rows.iter().any(|(_, v)| v == b"right-v101"));
}

#[test]
fn truncate_interleaved_parent_leaves_children_intact() {
    let mut tablet = LocalTablet::new(LsmConfig::default());
    tablet
        .execute_sql(
            "CREATE TABLE GROUP app SHARD BY RANGE; \
             CREATE TABLE tenants (tenant_id INT, name TEXT, PRIMARY KEY ((tenant_id))) IN TABLE GROUP app; \
             CREATE TABLE orders (tenant_id INT, order_id INT, note TEXT, PRIMARY KEY ((tenant_id), order_id)) \
                 IN TABLE GROUP app INTERLEAVE IN PARENT tenants;",
        )
        .unwrap();

    tablet
        .put_row("app", "tenants", &[KeyCol::Int(1)], &[], b"t1".to_vec())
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

    let res = tablet.execute_sql("TRUNCATE TABLE tenants;").unwrap();
    assert_eq!(res.len(), 1);
    match &res[0] {
        ExecResult::DroppedChunks(chunks) => {
            assert!(
                chunks.is_empty(),
                "truncating an interleaved parent must not drop the shared CF"
            );
        }
        other => panic!("expected DroppedChunks, got {other:?}"),
    }

    let (tenants, _) = tablet
        .scan_table("app", "tenants", &[KeyCol::Int(1)])
        .unwrap();
    assert!(
        tenants.is_empty(),
        "truncating an interleaved parent must delete its rows from LSM"
    );

    let (orders, _) = tablet
        .scan_table("app", "orders", &[KeyCol::Int(1)])
        .unwrap();
    assert_eq!(orders.len(), 1);
    assert_eq!(orders[0].1, b"ord-10");
}

#[test]
fn flat_composite_pk_preserves_order_after_desc_column() {
    let stmts = parse_statements(
        "CREATE TABLE events (a INT, b INT, c INT, PRIMARY KEY (a, b DESC, c));",
    )
    .unwrap();
    assert_eq!(stmts.len(), 1);
    match &stmts[0] {
        MorzeStmt::CreateTable(ct) => {
            assert_eq!(ct.partition_cols, vec!["a".to_string()]);
            assert_eq!(
                ct.clustering_cols,
                vec![("b".to_string(), true), ("c".to_string(), false)]
            );
        }
        other => panic!("expected CreateTable, got {other:?}"),
    }
}

#[test]
fn validate_split_key_composite_range_and_local_index_rules() {
    let mut cat = Catalog::new();
    cat.create_table_group("obj_store", ShardStrategy::Range)
        .unwrap();
    cat.create_table_group("unsharded", ShardStrategy::None)
        .unwrap();

    let objects_stmt = match parse_statement(
        "CREATE TABLE objects (bucket_id INT, obj_key TEXT, created_at INT, size_bytes INT, \
         PRIMARY KEY ((bucket_id), obj_key DESC)) IN TABLE GROUP obj_store",
    )
    .unwrap()
    {
        MorzeStmt::CreateTable(s) => s,
        _ => unreachable!(),
    };
    cat.create_table(&objects_stmt).unwrap();

    let group = cat.get_group("obj_store").unwrap().clone();
    let tables: Vec<_> = group.tables.values().cloned().collect();

    let part_only_key = encode_key(&[KeyCol::Int(7)], &[]);
    let composite_key = encode_key(
        &[KeyCol::Int(7), KeyCol::Text("dir/a.bin")],
        &[KeySpec::asc(), KeySpec::desc()],
    );
    let too_many_cols_key = encode_key(
        &[
            KeyCol::Int(7),
            KeyCol::Text("dir/a.bin"),
            KeyCol::Int(999),
        ],
        &[KeySpec::asc(), KeySpec::desc(), KeySpec::asc()],
    );

    // No local indexes: composite RANGE sub-partition split is accepted.
    assert!(validate_split_key_for_group(&group, &tables, &part_only_key).is_ok());
    assert!(validate_split_key_for_group(&group, &tables, &composite_key).is_ok());
    assert!(validate_split_key_for_group(&group, &tables, &[]).is_err());
    assert!(
        validate_split_key_for_group(&group, &tables, &too_many_cols_key).is_err(),
        "split key with more columns than PK must be rejected"
    );

    // Local index that INCLUDES the full split-key prefix (bucket_id, obj_key): allowed.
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
    let group_with_ok_idx = cat.get_group("obj_store").unwrap().clone();
    let tables_with_ok_idx: Vec<_> = group_with_ok_idx.tables.values().cloned().collect();
    assert!(
        validate_split_key_for_group(&group_with_ok_idx, &tables_with_ok_idx, &composite_key)
            .is_ok()
    );

    // Local index that LACKS the split-key prefix (bucket_id, created_at):
    // partition-only split is still OK, sub-partition split MUST be rejected.
    cat.add_local_index(
        "obj_store",
        "objects",
        "idx_bucket_created",
        vec!["bucket_id".to_string(), "created_at".to_string()],
    )
    .unwrap();
    let group_with_bad_idx = cat.get_group("obj_store").unwrap().clone();
    let tables_with_bad_idx: Vec<_> = group_with_bad_idx.tables.values().cloned().collect();
    assert!(
        validate_split_key_for_group(&group_with_bad_idx, &tables_with_bad_idx, &part_only_key)
            .is_ok()
    );
    let err =
        validate_split_key_for_group(&group_with_bad_idx, &tables_with_bad_idx, &composite_key)
            .expect_err("sub-partition split must be rejected when local index lacks prefix");
    assert!(
        err.to_string().contains("idx_bucket_created"),
        "unexpected error message: {err}"
    );

    // SHARD BY NONE rejects splits.
    let none_group = cat.get_group("unsharded").unwrap().clone();
    assert!(validate_split_key_for_group(&none_group, &[], &part_only_key).is_err());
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
    assert_eq!(t_bind.cf_id, tenants.cf_id);
    assert_eq!(t_bind.table_id, 0);
    assert!(!t_bind.is_index);
    assert!(!t_bind.has_rowid);
    assert_eq!(t_bind.key_prefix, part_prefix);
    assert_eq!(t_bind.key_specs.len(), 1);
    assert_eq!(t_bind.key_specs[0], KeySpec::asc());

    let o_bind = orders.to_binding(&part_prefix, false);
    assert_eq!(o_bind.cf_id, tenants.cf_id);
    assert_eq!(o_bind.table_id, orders.table_id);
    assert_eq!(o_bind.table_id, 0x0002);
    assert_eq!(o_bind.key_prefix, part_prefix);
    assert_eq!(o_bind.key_specs, vec![KeySpec::asc(), KeySpec::desc()]);
    assert_eq!(
        o_bind.full_prefix(),
        cat.encode_row_prefix("app", "orders", &[KeyCol::Int(42)])
            .unwrap()
    );

    let a_bind = audit.to_binding(&part_prefix, true);
    assert_eq!(a_bind.cf_id, audit.cf_id);
    assert_ne!(a_bind.cf_id, tenants.cf_id);
    assert_eq!(a_bind.table_id, 0);
    assert!(a_bind.has_rowid);
    assert_eq!(
        a_bind.key_prefix,
        cat.encode_row_prefix("app", "audit_logs", &[KeyCol::Int(42)])
            .unwrap()
    );
    assert_eq!(a_bind.key_specs, vec![KeySpec::asc(), KeySpec::asc()]);

    // Inlined split key with 2-byte table_id between partition and DESC clustering col.
    let group = cat.get_group("app").unwrap().clone();
    let mut inlined_split = cat
        .encode_row_prefix("app", "orders", &[KeyCol::Int(42)])
        .unwrap();
    inlined_split.extend_from_slice(&encode_key(&[KeyCol::Int(100)], &[KeySpec::desc()]));
    assert!(validate_split_key_for_group(&group, &[orders], &inlined_split).is_ok());
}
