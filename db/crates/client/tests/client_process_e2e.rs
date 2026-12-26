use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use morzedb_client::{params, ClientConfig, MorzeDb};

fn find_mdnode_bin() -> Option<PathBuf> {
    if let Ok(exe) = std::env::current_exe() {
        for ancestor in exe.ancestors().skip(1) {
            for candidate in [
                ancestor.join("mdnode"),
                ancestor.join("debug").join("mdnode"),
                ancestor.join("release").join("mdnode"),
            ] {
                if candidate.is_file() {
                    return Some(candidate);
                }
            }
        }
    }
    None
}

fn free_local_addr() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("local addr").to_string()
}

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn wait_for_health(addr: &str, timeout: Duration) -> MorzeDb {
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(db) = MorzeDb::connect(ClientConfig {
            anchor_addrs: vec![addr.to_string()],
            request_timeout: Duration::from_secs(2),
            max_retries: 3,
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(50),
            ..ClientConfig::default()
        }) {
            if let Ok(health) = db.cluster_health(addr) {
                if health.status.eq_ignore_ascii_case("ok") {
                    return db;
                }
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for mdnode at {addr} to become healthy"
        );
        thread::sleep(Duration::from_millis(25));
    }
}

#[test]
fn mdnode_binary_process_e2e_crud_and_clean_restart() {
    let Some(bin) = find_mdnode_bin() else {
        eprintln!("skipping mdnode_binary_process_e2e_crud_and_clean_restart: mdnode binary not built");
        return;
    };

    static SEQ: AtomicU64 = AtomicU64::new(1);
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let data_dir = std::env::temp_dir().join(format!(
        "morzedb-client-proc-e2e-{}-{seq}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&data_dir);
    std::fs::create_dir_all(&data_dir).expect("create data_dir");

    let addr = free_local_addr();
    let child = Command::new(&bin)
        .args([
            "--id",
            "1",
            "--bind",
            &addr,
            "--data-dir",
            data_dir.to_str().expect("utf8 path"),
            "--lanes",
            "1",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn mdnode");
    let mut guard = ChildGuard(child);

    let db = wait_for_health(&addr, Duration::from_secs(10));
    db.register_group("default", 1);
    db.exec_ddl("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
        .expect("create table");
    let inserted = db
        .partition("default", b"k1")
        .exec(
            "INSERT INTO items (id, name) VALUES (?1, ?2)",
            params![1_i64, "widget"],
        )
        .expect("insert row");
    assert_eq!(inserted, 1);

    let rows = db
        .partition("default", b"k1")
        .query("SELECT id, name FROM items WHERE id = ?1", params![1_i64])
        .expect("select row");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<i64>(0).unwrap(), 1);
    assert_eq!(rows[0].get::<String>(1).unwrap(), "widget");

    // Terminate and restart mdnode cleanly on the same bind address and data dir.
    let _ = guard.0.kill();
    let _ = guard.0.wait();
    drop(guard);

    let child2 = Command::new(&bin)
        .args([
            "--id",
            "1",
            "--bind",
            &addr,
            "--data-dir",
            data_dir.to_str().expect("utf8 path"),
            "--lanes",
            "1",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("restart mdnode");
    let mut guard2 = ChildGuard(child2);

    let db2 = wait_for_health(&addr, Duration::from_secs(10));
    let health2 = db2.cluster_health(&addr).expect("health after restart");
    assert_eq!(health2.node_id, 1);

    let _ = guard2.0.kill();
    let _ = guard2.0.wait();
    let _ = std::fs::remove_dir_all(&data_dir);
}
