//! Integration tests for `MorzeRaftFs` crash-safety and concurrency:
//! - Atomic `rewrite_all` via sibling temp + rename (no orphan `.tmp.*` files).
//! - Concurrent `read_at` across `rewrite_all` (no torn reads, no state-lock blocking).
//! - `recover_unsealed_tail` behavior for acked, empty, and missing files.

use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode::wire::{Anchor, AnchorPeer};
use cnode_server::node::{CnodeConfig, CnodeHandle, CnodeServer};
use diskio::FlushPolicy;
use lfsnode::server::{LfsConfig, LfsHandle, LfsServer};
use morze_cnode_client::CnodeClient;
use morze_fs_client::FsClientPool;
use morze_tikv_adapter::MorzeRaftFs;
use raft_engine::env::{FileSystem, Handle, Permission};

struct ChildGuard(Vec<Child>);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        for mut child in self.0.drain(..) {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

struct TestCluster {
    tmp_dir: PathBuf,
    anchor: Anchor,
    pool: Arc<FsClientPool>,
    lfs: Option<LfsHandle>,
    snodes: Option<ChildGuard>,
    cnode: Option<CnodeHandle>,
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        if let Some(mut lfs) = self.lfs.take() {
            lfs.join();
        }
        drop(self.snodes.take());
        if let Some(mut cnode) = self.cnode.take() {
            cnode.stop();
            cnode.join();
        }
        let _ = std::fs::remove_dir_all(&self.tmp_dir);
    }
}

fn free_udp_port() -> u16 {
    let sock = UdpSocket::bind("127.0.0.1:0").expect("bind ephemeral port");
    sock.local_addr().unwrap().port()
}

fn bin_path(name: &str) -> PathBuf {
    let key = format!("MORZE_{}_BIN", name.to_uppercase().replace('-', "_"));
    if let Ok(p) = std::env::var(&key) {
        if !p.is_empty() {
            return PathBuf::from(p);
        }
    }
    if name == "morze-ctl" {
        if let Ok(p) = std::env::var("MORZE_CTL_BIN") {
            if !p.is_empty() {
                return PathBuf::from(p);
            }
        }
    }
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir.parent().unwrap().parent().unwrap();
    repo_root.join("target").join("release").join(name)
}

fn unique_tmp_dir(prefix: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("{prefix}_{}_{}", std::process::id(), nanos));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn start_cluster(prefix: &str) -> TestCluster {
    let snode_bin = bin_path("snode");
    assert!(
        snode_bin.exists(),
        "build snode release binary first: {}",
        snode_bin.display()
    );

    let tmp_dir = unique_tmp_dir(prefix);
    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0xDEAD_BEEF_CAFE_0001,
        peers: vec![AnchorPeer {
            id: 1,
            addr: format!("127.0.0.1:{cnode_port}"),
        }],
        auth_token: None,
    };
    let anchor_path = tmp_dir.join("anchor.json");
    anchor.save(&anchor_path).expect("save anchor.json");

    let cnode_addr: SocketAddr = anchor.peers[0].addr.parse().unwrap();
    let cnode = CnodeServer::spawn(CnodeConfig::new(
        1,
        anchor.clone(),
        tmp_dir.join("cnode-1.redb"),
        cnode_addr,
    ))
    .expect("spawn CnodeServer");

    let mut cnode_client = CnodeClient::from_anchor(&anchor).expect("cnode client");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(st) = cnode_client.status() {
            if st.leader_id != 0 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "cnode failed to elect leader");
        std::thread::sleep(Duration::from_millis(50));
    }

    let mut snodes = ChildGuard(Vec::new());
    for i in 1..=3u64 {
        let port = free_udp_port();
        let child = Command::new(&snode_bin)
            .args([
                "--bind-ip",
                "127.0.0.1",
                "--port",
                &port.to_string(),
                "--lanes",
                "1",
                "--mem",
                "--cnode-anchor",
                anchor_path.to_str().unwrap(),
                "--node-id",
                &i.to_string(),
                "--rack",
                &format!("rack-{i}"),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn snode");
        snodes.0.push(child);
    }

    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(map) = cnode_client.get_map(0) {
            if map.nodes.len() == 3 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "not all 3 snodes registered");
        std::thread::sleep(Duration::from_millis(100));
    }

    let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let policy = PoolPolicy {
        device_class: None,
        failure_domain_level: "rack".to_string(),
        flush_policy: FlushPolicy::Fsync,
        default_protection: rep32,
        allowed_protections: vec![rep32],
        max_bytes: None,
        domain_constraints: Vec::new(),
        is_meta: false,
    };
    cnode_client
        .create_pool(1, "raft-pool".to_string(), policy, 64)
        .expect("create pool 1");

    let lfs_addr: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let lfs = LfsServer::spawn(LfsConfig::new(1, anchor.clone(), lfs_addr))
        .expect("spawn lfsnode 1");

    let pool = Arc::new(FsClientPool::from_anchor(anchor.clone(), 4));
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(nodes) = pool.with_client(|c| c.discover_nodes()) {
            if !nodes.is_empty() {
                break;
            }
        }
        assert!(Instant::now() < deadline, "lfsnode failed to register");
        std::thread::sleep(Duration::from_millis(50));
    }
    pool.with_client(|c| c.init_root(1)).expect("init_root");

    TestCluster {
        tmp_dir,
        anchor,
        pool,
        lfs: Some(lfs),
        snodes: Some(snodes),
        cnode: Some(cnode),
    }
}

#[test]
fn atomic_rewrite_leaves_no_orphan_tmp_and_survives_cold_reopen() {
    let cluster = start_cluster("morze_tikv_atomic_rewrite");
    let raft_dir = cluster.tmp_dir.join("raftlog");
    let file_path = raft_dir.join("00000001.raftlog");
    let fs = MorzeRaftFs::new(Arc::clone(&cluster.pool));

    let handle = Arc::new(fs.create(&file_path).expect("create"));
    let mut writer = fs.new_writer(Arc::clone(&handle)).expect("writer");

    let initial = vec![0xAAu8; 4096];
    writer.write_all(&initial).expect("write initial");
    handle.sync().expect("sync initial");

    // Non-sequential overwrite triggers atomic rewrite_all (temp + rename).
    writer.seek(SeekFrom::Start(128)).expect("seek 128");
    let patch = vec![0x55u8; 512];
    writer.write_all(&patch).expect("overwrite");

    let mut expected = initial.clone();
    expected[128..640].copy_from_slice(&patch);

    // No orphan .tmp.* entries in the LFS parent directory.
    let lfs_parent = {
        let p = handle.lfs_path();
        p[..p.rfind('/').unwrap()].to_string()
    };
    let entries = cluster
        .pool
        .with_client(|c| c.readdir(&lfs_parent))
        .expect("readdir");
    assert_eq!(entries.len(), 1, "expected only target file, got {entries:?}");
    assert_eq!(entries[0].0, "00000001.raftlog");

    // Truncate into flushed prefix triggers a second atomic rewrite_all.
    handle.truncate(1024).expect("truncate 1024");
    expected.truncate(1024);

    let entries = cluster
        .pool
        .with_client(|c| c.readdir(&lfs_parent))
        .expect("readdir after truncate");
    assert_eq!(
        entries.len(),
        1,
        "expected no orphan .tmp.* after truncate, got {entries:?}"
    );

    // Verify live read.
    let mut reader = fs.new_reader(Arc::clone(&handle)).expect("reader");
    let mut got = Vec::new();
    reader.read_to_end(&mut got).expect("read_to_end");
    assert_eq!(got, expected);

    drop(reader);
    drop(writer);
    drop(handle);

    // Cold reopen with fresh pool verifies durable bytes and size.
    let fresh_pool = Arc::new(FsClientPool::from_anchor(cluster.anchor.clone(), 4));
    let fresh_fs = MorzeRaftFs::new(fresh_pool);
    let reopened = Arc::new(
        fresh_fs
            .open(&file_path, Permission::ReadOnly)
            .expect("cold reopen"),
    );
    assert_eq!(reopened.file_size().unwrap(), expected.len());
    let mut rr = fresh_fs.new_reader(Arc::clone(&reopened)).expect("reader");
    let mut got_reopened = Vec::new();
    rr.read_to_end(&mut got_reopened).expect("read_to_end");
    assert_eq!(got_reopened, expected);
}

#[test]
fn concurrent_reads_across_rewrites_never_tear() {
    let cluster = start_cluster("morze_tikv_concurrent_rw");
    let raft_dir = cluster.tmp_dir.join("raftlog");
    let file_path = raft_dir.join("00000002.raftlog");
    let fs = Arc::new(MorzeRaftFs::new(Arc::clone(&cluster.pool)));

    let payload_len = 4096usize;
    let handle = Arc::new(fs.create(&file_path).expect("create"));
    {
        let mut writer = fs.new_writer(Arc::clone(&handle)).expect("writer");
        writer.write_all(&vec![1u8; payload_len]).expect("initial write");
        handle.sync().expect("initial sync");
    }

    let stop = Arc::new(AtomicBool::new(false));
    let stop_reader = Arc::clone(&stop);
    let fs_reader = Arc::clone(&fs);
    let handle_reader = Arc::clone(&handle);
    let reader_thread = std::thread::spawn(move || {
        let mut reads = 0usize;
        let mut buf = vec![0u8; payload_len];
        while !stop_reader.load(Ordering::Acquire) {
            let mut reader = fs_reader
                .new_reader(Arc::clone(&handle_reader))
                .expect("new_reader");
            let n = reader.read(&mut buf).expect("concurrent read_at");
            assert_eq!(n, payload_len, "short read: got {n}");
            let first = buf[0];
            assert!(
                buf.iter().all(|&b| b == first),
                "torn read detected across concurrent rewrite_all"
            );
            reads += 1;
        }
        reads
    });

    // Repeatedly overwrite from offset 0 so every iteration runs atomic rewrite_all.
    let mut writer = fs.new_writer(Arc::clone(&handle)).expect("writer");
    for gen in 2u8..=16u8 {
        writer.seek(SeekFrom::Start(0)).expect("seek 0");
        writer.write_all(&vec![gen; payload_len]).expect("rewrite");
        handle.sync().expect("sync");
    }
    stop.store(true, Ordering::Release);
    let reads = reader_thread.join().expect("reader thread panicked");
    assert!(reads > 0, "reader thread should have completed at least one read");
}

#[test]
fn recover_unsealed_tail_acked_empty_and_missing() {
    let cluster = start_cluster("morze_tikv_recover");
    let raft_dir = cluster.tmp_dir.join("raftlog");
    let acked_path = raft_dir.join("acked.raftlog");
    let empty_path = raft_dir.join("empty.raftlog");
    let missing_path = raft_dir.join("missing.raftlog");

    let fs = MorzeRaftFs::new(Arc::clone(&cluster.pool));

    let acked_data: Vec<u8> = (0..2048).map(|i| (i % 251) as u8).collect();
    {
        let h = Arc::new(fs.create(&acked_path).expect("create acked"));
        let mut w = fs.new_writer(Arc::clone(&h)).expect("writer");
        w.write_all(&acked_data).expect("write acked");
        h.sync().expect("sync acked");

        let _empty = fs.create(&empty_path).expect("create empty");
    }

    let fresh_pool = Arc::new(FsClientPool::from_anchor(cluster.anchor.clone(), 4));
    let fresh_fs = MorzeRaftFs::new(fresh_pool);

    // Acked unsealed tail recovers exact length and bytes.
    let h_acked = Arc::new(
        fresh_fs
            .open(&acked_path, Permission::ReadWrite)
            .expect("open acked"),
    );
    assert_eq!(h_acked.file_size().unwrap(), acked_data.len());
    let mut buf = Vec::new();
    fresh_fs
        .new_reader(Arc::clone(&h_acked))
        .expect("reader")
        .read_to_end(&mut buf)
        .expect("read acked");
    assert_eq!(buf, acked_data);

    // Empty file recovers length 0.
    let h_empty = fresh_fs
        .open(&empty_path, Permission::ReadOnly)
        .expect("open empty");
    assert_eq!(h_empty.file_size().unwrap(), 0);

    // Missing file returns NotFound.
    match fresh_fs.open(&missing_path, Permission::ReadOnly) {
        Ok(_) => panic!("expected NotFound for missing file"),
        Err(e) => assert_eq!(e.kind(), ErrorKind::NotFound, "unexpected error: {e}"),
    }
}
