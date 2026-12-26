//! Live end-to-end streaming scan tests: scan_range across single and split
//! shards, skip_scan_prefixes, and fan_out_partitions.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use morzedb_client::{params, ClientConfig, MorzeDb, RpcTransport, TcpTransport};
use morzedb_mdnode::{MdnodeConfig, MdnodeServer};
use morzedb_proto::{OutboxEntry, RpcRequest};

static TEST_SEQ: AtomicU64 = AtomicU64::new(1);

fn temp_data_dir(label: &str) -> std::path::PathBuf {
    let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "morzedb-client-scans-{}-{}-{seq}",
        std::process::id(),
        label
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create temp data dir");
    dir
}

fn start_server(label: &str) -> (MdnodeServer, std::path::PathBuf) {
    let data_dir = temp_data_dir(label);
    let cfg = MdnodeConfig {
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
        ..MdnodeConfig::default()
    };
    let (server, _store) = MdnodeServer::start_in_memory(cfg).expect("start mdnode server");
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
    db.register_group("kv_range", 1);
    db
}

fn seed_kv_entries(addr: &str, keys: &[&[u8]]) {
    let transport = TcpTransport::new();
    let entries: Vec<OutboxEntry> = keys
        .iter()
        .enumerate()
        .map(|(i, k)| OutboxEntry {
            outbox_seq: (i + 1) as u64,
            op_kind: "put".to_string(),
            target_hash: k.to_vec(),
            delta: (i + 1) as i64,
        })
        .collect();
    transport
        .call(
            addr,
            &RpcRequest::OutboxApply {
                target_shard_id: 1,
                source_shard_id: 7,
                entries,
            },
            Duration::from_secs(5),
        )
        .expect("seed kv entries");
}

#[test]
fn scan_range_single_and_split_shards_no_lost_or_dup_keys() {
    let (mut server, data_dir) = start_server("scan_range");
    let addr = server.local_addr().to_string();
    let db = connect_client(server.local_addr());

    let keys: Vec<&[u8]> = vec![
        b"aa01", b"aa02", b"ab01", b"ba01", b"mm01", b"mz01", b"za01", b"zz99",
    ];
    seed_kv_entries(&addr, &keys);

    // Single shard scan with small page size (forces pagination).
    let single_keys: Vec<Vec<u8>> = db
        .scan_range("kv_range", 0, b"", b"", 2)
        .map(|r| r.expect("scan pair").key)
        .collect();
    let expected: Vec<Vec<u8>> = keys.iter().map(|k| k.to_vec()).collect();
    assert_eq!(single_keys, expected);

    // Bounded sub-range on single shard.
    let sub_keys: Vec<Vec<u8>> = db
        .scan_range("kv_range", 0, b"aa02", b"mz01", 2)
        .map(|r| r.expect("sub scan").key)
        .collect();
    assert_eq!(
        sub_keys,
        vec![
            b"aa02".to_vec(),
            b"ab01".to_vec(),
            b"ba01".to_vec(),
            b"mm01".to_vec(),
        ]
    );

    // Split shard 1 at "mm" and verify streaming scan stitches seamlessly.
    let (_left_id, _right_id, _epoch) = db.split_shard(1, b"mm").expect("split shard 1");
    let split_keys: Vec<Vec<u8>> = db
        .scan_range("kv_range", 0, b"", b"", 2)
        .map(|r| r.expect("split scan pair").key)
        .collect();
    assert_eq!(split_keys, expected);

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn skip_scan_prefixes_distinct_and_ordered() {
    let (mut server, data_dir) = start_server("skip_scan");
    let addr = server.local_addr().to_string();
    let db = connect_client(server.local_addr());

    let keys: Vec<&[u8]> = vec![
        b"aa01", b"aa02", b"aa03", b"bb01", b"bb02", b"cc01", b"dd01", b"dd99",
    ];
    seed_kv_entries(&addr, &keys);

    let prefixes: Vec<Vec<u8>> = db
        .skip_scan_prefixes("kv_range", 0, 2, b"", 10)
        .map(|r| r.expect("prefix"))
        .collect();
    assert_eq!(
        prefixes,
        vec![
            b"aa".to_vec(),
            b"bb".to_vec(),
            b"cc".to_vec(),
            b"dd".to_vec(),
        ]
    );

    // Limit smaller than distinct count.
    let limited: Vec<Vec<u8>> = db
        .skip_scan_prefixes("kv_range", 0, 2, b"", 2)
        .map(|r| r.expect("prefix"))
        .collect();
    assert_eq!(limited, vec![b"aa".to_vec(), b"bb".to_vec()]);

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn fan_out_partitions_across_split_shards() {
    let (mut server, data_dir) = start_server("fan_out");
    let db = connect_client(server.local_addr());

    db.exec_ddl("CREATE TABLE tenants (id INTEGER PRIMARY KEY, name TEXT)")
        .expect("create tenants");
    db.partition("kv_range", b"a1")
        .exec(
            "INSERT INTO tenants (id, name) VALUES (?, ?)",
            params![1_i64, "shared"],
        )
        .expect("seed row");

    let (_left_id, _right_id, _epoch) = db.split_shard(1, b"m").expect("split shard 1");

    // Distinct keys now live on left and right child shards.
    db.partition("kv_range", b"a1")
        .exec(
            "INSERT INTO tenants (id, name) VALUES (?, ?)",
            params![2_i64, "left-only"],
        )
        .expect("insert left");
    db.partition("kv_range", b"z9")
        .exec(
            "INSERT INTO tenants (id, name) VALUES (?, ?)",
            params![3_i64, "right-only"],
        )
        .expect("insert right");

    let results = db
        .fan_out_partitions(
            "kv_range",
            &[b"a1", b"z9"],
            "SELECT name FROM tenants ORDER BY id",
            params![],
        )
        .expect("fan_out_partitions");
    assert_eq!(results.len(), 2);

    let left_names: Vec<String> = results[0]
        .as_ref()
        .expect("left ok")
        .iter()
        .map(|r| r.get::<String>(0).unwrap())
        .collect();
    let right_names: Vec<String> = results[1]
        .as_ref()
        .expect("right ok")
        .iter()
        .map(|r| r.get::<String>(0).unwrap())
        .collect();
    assert_eq!(left_names, vec!["shared", "left-only"]);
    // Zero-copy LSM split places pre-split key [table_id:2B][rowid] (< b"m") in left only.
    assert_eq!(right_names, vec!["right-only"]);

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}
