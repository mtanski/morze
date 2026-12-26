//! Live end-to-end CRUD, type conversion, prepared statement, and error tests
//! against a real TCP `MdnodeServer`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use morzedb_client::{params, ClientConfig, FromRow, MorzeDb, MorzeDbError, Row};
use morzedb_mdnode::{MdnodeConfig, MdnodeServer};

static TEST_SEQ: AtomicU64 = AtomicU64::new(1);

fn temp_data_dir(label: &str) -> std::path::PathBuf {
    let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "morzedb-client-crud-{}-{}-{seq}",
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
    db.register_group("tenants", 1);
    db
}

#[derive(Debug, PartialEq)]
struct TenantRow {
    id: i64,
    name: String,
    balance: f64,
    active: bool,
    payload: Vec<u8>,
    note: Option<String>,
}

impl FromRow for TenantRow {
    fn from_row(row: &Row) -> Result<Self, MorzeDbError> {
        Ok(Self {
            id: row.get_by_name("id")?,
            name: row.get_by_name("name")?,
            balance: row.get_by_name("balance")?,
            active: row.get_by_name("active")?,
            payload: row.get_by_name("payload")?,
            note: row.get_by_name("note")?,
        })
    }
}

#[test]
fn live_crud_all_types_and_from_row() {
    let (mut server, data_dir) = start_server("types");
    let db = connect_client(server.local_addr());

    let schema_ver = db
        .exec_ddl(
            "CREATE TABLE tenants (id INTEGER PRIMARY KEY, name TEXT, balance REAL, active INTEGER, payload BLOB, note TEXT)",
        )
        .expect("exec_ddl");
    assert!(schema_ver >= 1);

    let p = db.partition("tenants", b"tenant-1");

    let blob1 = vec![0xDE, 0xAD, 0xBE, 0xEF];
    let affected = p
        .exec(
            "INSERT INTO tenants (id, name, balance, active, payload, note) VALUES (?, ?, ?, ?, ?, ?)",
            params![1_i64, "acme", 123.5_f64, true, blob1.clone(), Some("vip")],
        )
        .expect("insert row 1");
    assert_eq!(affected, 1);

    let none_note: Option<String> = None;
    let blob2 = vec![0x01, 0x02, 0x03];
    let affected = p
        .exec(
            "INSERT INTO tenants (id, name, balance, active, payload, note) VALUES (?, ?, ?, ?, ?, ?)",
            params![2_i64, "globex", 0.25_f64, false, blob2.clone(), none_note],
        )
        .expect("insert row 2");
    assert_eq!(affected, 1);

    let rows: Vec<TenantRow> = p
        .query_as(
            "SELECT id, name, balance, active, payload, note FROM tenants ORDER BY id",
            params![],
        )
        .expect("query_as");
    assert_eq!(
        rows,
        vec![
            TenantRow {
                id: 1,
                name: "acme".to_string(),
                balance: 123.5,
                active: true,
                payload: blob1,
                note: Some("vip".to_string()),
            },
            TenantRow {
                id: 2,
                name: "globex".to_string(),
                balance: 0.25,
                active: false,
                payload: blob2,
                note: None,
            },
        ]
    );

    // Check positional Row::get and TypeMismatch.
    let raw_rows = p
        .query(
            "SELECT id, name FROM tenants WHERE id = ?",
            params![1_i64],
        )
        .expect("raw query");
    assert_eq!(raw_rows.len(), 1);
    assert_eq!(raw_rows[0].get::<i64>(0).expect("get id"), 1);
    assert_eq!(raw_rows[0].get::<String>(1).expect("get name"), "acme");

    let err = raw_rows[0].get::<String>(0).expect_err("expected TypeMismatch");
    match err {
        MorzeDbError::TypeMismatch {
            column,
            expected,
            got,
        } => {
            assert_eq!(column, "id");
            assert_eq!(expected, "TEXT");
            assert_eq!(got, "INT");
        }
        other => panic!("expected TypeMismatch, got {other:?}"),
    }

    // Check query_one (ok, NoRows, TooManyRows) and query_opt.
    let single: TenantRow = p
        .query_one(
            "SELECT id, name, balance, active, payload, note FROM tenants WHERE id = ?",
            params![1_i64],
        )
        .expect("query_one ok");
    assert_eq!(single.name, "acme");

    let no_rows = p.query_one::<TenantRow>(
        "SELECT id, name, balance, active, payload, note FROM tenants WHERE id = ?",
        params![999_i64],
    );
    assert!(matches!(no_rows, Err(MorzeDbError::NoRows)));

    let too_many = p.query_one::<TenantRow>(
        "SELECT id, name, balance, active, payload, note FROM tenants",
        params![],
    );
    assert!(matches!(too_many, Err(MorzeDbError::TooManyRows)));

    let opt_some: Option<TenantRow> = p
        .query_opt(
            "SELECT id, name, balance, active, payload, note FROM tenants WHERE id = ?",
            params![2_i64],
        )
        .expect("query_opt some");
    assert_eq!(opt_some.expect("some").name, "globex");

    let opt_none: Option<TenantRow> = p
        .query_opt(
            "SELECT id, name, balance, active, payload, note FROM tenants WHERE id = ?",
            params![999_i64],
        )
        .expect("query_opt none");
    assert!(opt_none.is_none());

    // Prepared statements: exec_prepared and query_prepared.
    let insert_stmt = db
        .prepare("INSERT INTO tenants (id, name, balance, active, payload, note) VALUES (?, ?, ?, ?, ?, ?)")
        .expect("prepare insert");
    let select_stmt = db
        .prepare("SELECT name, balance FROM tenants WHERE id = ?")
        .expect("prepare select");

    let affected = p
        .exec_prepared(
            &insert_stmt,
            params![3_i64, "initech", 9.75_f64, true, vec![0xAA_u8], Some("prep")],
        )
        .expect("exec_prepared");
    assert_eq!(affected, 1);

    let prep_rows = p
        .query_prepared(&select_stmt, params![3_i64])
        .expect("query_prepared");
    assert_eq!(prep_rows.len(), 1);
    assert_eq!(prep_rows[0].get_by_name::<String>("name").unwrap(), "initech");
    assert_eq!(prep_rows[0].get_by_name::<f64>("balance").unwrap(), 9.75);

    // Update and delete round-trip.
    p.exec(
        "UPDATE tenants SET name = ? WHERE id = ?",
        params!["acme-updated", 1_i64],
    )
    .expect("update");
    let updated: String = p
        .query_one::<Row>(
            "SELECT name FROM tenants WHERE id = ?",
            params![1_i64],
        )
        .expect("query updated")
        .get(0)
        .expect("get updated name");
    assert_eq!(updated, "acme-updated");

    p.exec("DELETE FROM tenants WHERE id = ?", params![2_i64])
        .expect("delete");
    let count: i64 = p
        .query_one::<Row>("SELECT COUNT(*) FROM tenants", params![])
        .expect("count")
        .get(0)
        .expect("get count");
    assert_eq!(count, 2);

    // Empty prepared SQL returns InvalidArgument.
    assert!(matches!(
        db.prepare("   "),
        Err(MorzeDbError::InvalidArgument(_))
    ));

    server.shutdown();
    let _ = std::fs::remove_dir_all(&data_dir);
}
