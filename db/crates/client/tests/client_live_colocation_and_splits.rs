//! Live end-to-end colocation, multi-table SQL, JOIN/ORDER BY DESC,
//! live shard split with StaleEpoch retry, and admin API tests.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use morzedb_client::{params, ClientConfig, MorzeDb, Row, RpcTransport, TcpTransport};
use morzedb_dbnode::{DbnodeConfig, DbnodeServer};
use morzedb_proto::{OutboxEntry, RpcRequest, RpcResponse};

static TEST_SEQ: AtomicU64 = AtomicU64::new(1);

fn temp_data_dir(label: &str) -> std::path::PathBuf {
    let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "morzedb-client-coloc-{}-{}-{seq}",
        std::process::id(),
        label
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create temp data dir");
    dir
}

fn start_server(label: &str) -> (DbnodeServer, std::path::PathBuf) {
    let data_dir = temp_data_dir(label);
    let cfg = DbnodeConfig {
        node_id: 1,
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        cnode_peers: Vec::new(),
        data_dir: data_dir.clone(),
        lanes: 2,
        lease_ttl_ms: 3_000,
        ingress_channel_cap: 128,
        block_cache_bytes: 4 * 1024 * 1024,
        memtable_budget_bytes: 4 * 1024 * 1024,
        max_open_shards: None,
        split_threshold_bytes: 64 * 1024 * 1024,
        tombstone_compaction_ratio: 0.25,
        clamped_waste_threshold: 0.50,
        ..DbnodeConfig::default()
    };
    let (server, _store) = DbnodeServer::start_in_memory(cfg).expect("start dbnode server");
    (server, data_dir)
}

fn connect_client(addr: std::net::SocketAddr) -> MorzeDb {
    let db = MorzeDb::connect(ClientConfig {
        anchor_addrs: vec![addr.to_string()],
        request_timeout: Duration::from_secs(5),
        max_retries: 5,
        initial_backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(50),
        ..ClientConfig::default()
    })
    .expect("connect morzedb client");
    db.register_group("orders", 1);
    db
}

#[test]
fn table_group_interleave_join_order_by_desc() {
    let (mut server, data_dir) = start_server("coloc");
    let db = connect_client(server.local_addr());

    db.exec_ddl("CREATE TABLE GROUP config_group SHARD BY HASH")
        .expect("create table group");
    db.exec_ddl(
        "CREATE TABLE tenants (tenant_id INT, name TEXT, PRIMARY KEY ((tenant_id))) IN TABLE GROUP config_group",
    )
    .expect("create tenants");
    db.exec_ddl(
        "CREATE TABLE orders (tenant_id INT, order_id INT, total INT, PRIMARY KEY ((tenant_id), order_id)) IN TABLE GROUP config_group INTERLEAVE IN PARENT tenants",
    )
    .expect("create orders");
    db.exec_ddl(
        "CREATE TABLE line_items (tenant_id INT, order_id INT, item_id INT, sku TEXT, qty INT, PRIMARY KEY ((tenant_id), order_id, item_id)) IN TABLE GROUP config_group INTERLEAVE IN PARENT orders",
    )
    .expect("create line_items");

    let p = db.partition("orders", b"tenant-1");
    p.exec(
        "INSERT INTO tenants (tenant_id, name) VALUES (?, ?)",
        params![1_i64, "alpha"],
    )
    .expect("insert tenant");
    p.exec(
        "INSERT INTO orders (tenant_id, order_id, total) VALUES (?, ?, ?)",
        params![1_i64, 101_i64, 50_i64],
    )
    .expect("insert order 101");
    p.exec(
        "INSERT INTO orders (tenant_id, order_id, total) VALUES (?, ?, ?)",
        params![1_i64, 102_i64, 120_i64],
    )
    .expect("insert order 102");
    p.exec(
        "INSERT INTO line_items (tenant_id, order_id, item_id, sku, qty) VALUES (?, ?, ?, ?, ?)",
        params![1_i64, 101_i64, 1_i64, "widget", 2_i64],
    )
    .expect("insert line_item 1");
    p.exec(
        "INSERT INTO line_items (tenant_id, order_id, item_id, sku, qty) VALUES (?, ?, ?, ?, ?)",
        params![1_i64, 102_i64, 2_i64, "gadget", 5_i64],
    )
    .expect("insert line_item 2");

    let joined: Vec<Row> = p
        .query(
            "SELECT t.name, o.order_id, li.sku, o.total \
             FROM tenants t \
             JOIN orders o ON o.tenant_id = t.tenant_id \
             JOIN line_items li ON li.order_id = o.order_id \
             ORDER BY o.total DESC",
            params![],
        )
        .expect("colocated join");
    assert_eq!(joined.len(), 2);
    assert_eq!(joined[0].get::<i64>(1).unwrap(), 102);
    assert_eq!(joined[0].get::<String>(2).unwrap(), "gadget");
    assert_eq!(joined[0].get::<i64>(3).unwrap(), 120);
    assert_eq!(joined[1].get::<i64>(1).unwrap(), 101);
    assert_eq!(joined[1].get::<String>(2).unwrap(), "widget");
    assert_eq!(joined[1].get::<i64>(3).unwrap(), 50);

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn live_split_retries_stale_epoch_and_preserves_rows() {
    let (mut server, data_dir) = start_server("split");
    let addr = server.local_addr().to_string();
    let db = connect_client(server.local_addr());

    db.exec_ddl("CREATE TABLE kv_range (id INTEGER PRIMARY KEY, key_name TEXT)")
        .expect("create kv_range");

    let p_left = db.partition("orders", b"a1");
    let p_right = db.partition("orders", b"z9");
    p_left
        .exec(
            "INSERT INTO kv_range (id, key_name) VALUES (?, ?)",
            params![1_i64, "a1"],
        )
        .expect("insert a1");
    p_right
        .exec(
            "INSERT INTO kv_range (id, key_name) VALUES (?, ?)",
            params![2_i64, "z9"],
        )
        .expect("insert z9");

    // Seed raw KV entries spanning the split boundary "m".
    let transport = TcpTransport::new();
    let _ = transport
        .call(
            &addr,
            &RpcRequest::OutboxApply {
                target_shard_id: 1,
                source_shard_id: 50,
                entries: vec![
                    OutboxEntry {
                        outbox_seq: 1,
                        op_kind: "put".to_string(),
                        target_hash: b"a1".to_vec(),
                        delta: 1,
                    },
                    OutboxEntry {
                        outbox_seq: 2,
                        op_kind: "put".to_string(),
                        target_hash: b"z9".to_vec(),
                        delta: 2,
                    },
                ],
            },
            Duration::from_secs(5),
        )
        .expect("seed kv entries");

    // Perform split while client still holds the old parent shard 1 route cached.
    let (left_id, right_id, split_epoch) = db.split_shard(1, b"m").expect("split shard 1");
    assert_ne!(left_id, right_id);
    assert!(split_epoch >= 2);

    // Client transparently refreshes routes on StaleEpoch and succeeds on both children.
    p_left
        .exec(
            "INSERT INTO kv_range (id, key_name) VALUES (?, ?)",
            params![3_i64, "b2"],
        )
        .expect("write left child after split");
    p_right
        .exec(
            "INSERT INTO kv_range (id, key_name) VALUES (?, ?)",
            params![4_i64, "y8"],
        )
        .expect("write right child after split");

    let left_route = db.explain_route("orders", b"a1").expect("explain left");
    let right_route = db.explain_route("orders", b"z9").expect("explain right");
    assert_eq!(left_route.shard_id, left_id);
    assert_eq!(right_route.shard_id, right_id);

    let left_count: i64 = p_left
        .query_one::<Row>("SELECT COUNT(*) FROM kv_range", params![])
        .expect("left count")
        .get(0)
        .unwrap();
    let right_count: i64 = p_right
        .query_one::<Row>("SELECT COUNT(*) FROM kv_range", params![])
        .expect("right count")
        .get(0)
        .unwrap();
    // Zero-copy LSM split partitions existing SQL rows (keyed by [table_id:2B][rowid])
    // into the left child (< b"m"); post-split writes route to their respective children.
    assert_eq!(left_count, 3);
    assert_eq!(right_count, 1);

    // Confirm raw KV entries landed on their respective child shards.
    match transport
        .call(
            &addr,
            &RpcRequest::ScanRange {
                shard_id: left_id,
                route_epoch: split_epoch,
                cf_id: 0,
                low_key: vec![],
                high_key: vec![],
                limit: 10,
            },
            Duration::from_secs(5),
        )
        .expect("scan left child")
    {
        RpcResponse::ScanRange { pairs, .. } => {
            assert!(
                pairs.iter().any(|p| p.key == b"a1"),
                "expected raw key a1 on left child, got {:?}",
                pairs.iter().map(|p| &p.key).collect::<Vec<_>>()
            );
            assert!(
                !pairs.iter().any(|p| p.key == b"z9"),
                "unexpected raw key z9 on left child"
            );
        }
        other => panic!("unexpected left scan: {other:?}"),
    }
    match transport
        .call(
            &addr,
            &RpcRequest::ScanRange {
                shard_id: right_id,
                route_epoch: split_epoch,
                cf_id: 0,
                low_key: vec![],
                high_key: vec![],
                limit: 10,
            },
            Duration::from_secs(5),
        )
        .expect("scan right child")
    {
        RpcResponse::ScanRange { pairs, .. } => {
            assert!(
                pairs.iter().any(|p| p.key == b"z9"),
                "expected raw key z9 on right child, got {:?}",
                pairs.iter().map(|p| &p.key).collect::<Vec<_>>()
            );
            assert!(
                !pairs.iter().any(|p| p.key == b"a1"),
                "unexpected raw key a1 on right child"
            );
        }
        other => panic!("unexpected right scan: {other:?}"),
    }

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn admin_apis_end_to_end() {
    let (mut server, data_dir) = start_server("admin");
    let addr = server.local_addr().to_string();
    let db = connect_client(server.local_addr());

    // list_shards & explain_route
    let shards = db.list_shards(None).expect("list_shards all");
    assert!(!shards.is_empty());
    let group_shards = db.list_shards(Some("orders")).expect("list_shards group");
    assert_eq!(group_shards.len(), 1);
    let route = db.explain_route("orders", b"k1").expect("explain_route");
    assert_eq!(route.shard_id, 1);

    // compact_shard on an empty shard reports 0 files compacted.
    let (files_compacted, _bytes) = db
        .compact_shard(1, Some(0), true)
        .expect("compact_shard");
    assert_eq!(files_compacted, 0);

    // cluster_health
    let health = db.cluster_health(&addr).expect("cluster_health");
    assert_eq!(health.node_id, 1);
    assert_eq!(health.status, "ok");
    assert!(health.shard_count >= 1);

    // temp_pin
    let expires_at_ms = db
        .temp_pin(&addr, b"target-hash-001", 5_000)
        .expect("temp_pin");
    assert!(expires_at_ms > 0);

    // list_table_groups / describe_table_group:
    // Populate sys_table_groups on shard 0 and verify both RPCs return expected metadata.
    let transport = TcpTransport::new();
    let _ = transport
        .call(
            &addr,
            &RpcRequest::Exec {
                shard_id: 0,
                route_epoch: 0,
                request_id: 901,
                sql: "CREATE TABLE sys_table_groups (group_name TEXT PRIMARY KEY, ddl_sql TEXT)"
                    .to_string(),
                params: vec![],
            },
            Duration::from_secs(5),
        )
        .expect("create sys_table_groups");
    let _ = transport
        .call(
            &addr,
            &RpcRequest::Exec {
                shard_id: 0,
                route_epoch: 0,
                request_id: 902,
                sql: "INSERT INTO sys_table_groups (group_name, ddl_sql) VALUES (?, ?)"
                    .to_string(),
                params: params!["config_group", "CREATE TABLE GROUP config_group"],
            },
            Duration::from_secs(5),
        )
        .expect("insert config_group");

    // Refresh routes so client learns shard 0's route_epoch created above.
    db.router().refresh().expect("refresh routes after shard 0 init");

    let groups = db.list_table_groups().expect("list_table_groups");
    assert_eq!(groups.len(), 1);
    assert_eq!(
        groups[0].get_by_name::<String>("group_name").unwrap(),
        "config_group"
    );

    let desc = db
        .describe_table_group("config_group")
        .expect("describe_table_group");
    assert_eq!(desc.as_deref(), Some("CREATE TABLE GROUP config_group"));

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}
