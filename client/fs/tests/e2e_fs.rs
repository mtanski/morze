//! End-to-end distributed filesystem test:
//! 1 `CnodeServer` + 3 RAM-backed `snode` processes + 2 `LfsServer` instances.

use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode_server::node::{CnodeConfig, CnodeServer};
use cnode::wire::{Anchor, AnchorPeer};
use diskio::FlushPolicy;
use lfsnode::model::{CompressionMode, DirSettings, FsProtectionSpec};
use lfsnode::server::{LfsConfig, LfsServer};
use morze_cnode_client::CnodeClient;
use morze_fs_client::FsClient;

struct ChildGuard(Vec<Child>);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        for mut child in self.0.drain(..) {
            let _ = child.kill();
            let _ = child.wait();
        }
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

#[test]
fn e2e_fs_lifecycle_split_merge_and_fsck() {
    let snode_bin = bin_path("snode");
    assert!(
        snode_bin.exists(),
        "build snode release binary first: {}",
        snode_bin.display()
    );

    let tmp_dir = std::env::temp_dir().join(format!("morze_fs_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    // 1. Spawn 1 CnodeServer.
    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0xF5F5_0001_0002_0003,
        peers: vec![AnchorPeer {
            id: 1,
            addr: format!("127.0.0.1:{cnode_port}"),
        }],
        auth_token: None,
    };
    let anchor_path = tmp_dir.join("anchor.json");
    anchor.save(&anchor_path).expect("save anchor.json");

    let cnode_addr: SocketAddr = anchor.peers[0].addr.parse().unwrap();
    let mut cnode_handle = CnodeServer::spawn(CnodeConfig::new(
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

    // 2. Spawn 3 RAM-backed snode processes across 3 racks.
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

    // 3. Create pool 1 (Replicate 3/2, rack domain).
    let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let policy = PoolPolicy {
        device_class: None,
        failure_domain_level: "rack".to_string(),
        flush_policy: FlushPolicy::Fsync,
        default_protection: rep32.clone(),
        allowed_protections: vec![rep32],
        max_bytes: None,
        domain_constraints: Vec::new(),
        is_meta: false,
    };
    cnode_client
        .create_pool(1, "fs-pool".to_string(), policy, 64)
        .expect("create pool 1");

    // 4. Spawn 2 LfsServer instances.
    let lfs1_addr: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let lfs2_addr: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let mut lfs1 = LfsServer::spawn(LfsConfig::new(1, anchor.clone(), lfs1_addr))
        .expect("spawn lfsnode 1");
    let mut lfs2 = LfsServer::spawn(LfsConfig::new(2, anchor.clone(), lfs2_addr))
        .expect("spawn lfsnode 2");

    // Wait for both lfsnode servers to register in cnode KV.
    let mut fs = FsClient::from_anchor(&anchor).expect("fs client");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(nodes) = fs.discover_nodes() {
            if nodes.len() == 2 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "not both lfsnodes registered");
        std::thread::sleep(Duration::from_millis(50));
    }

    // 5. Exercise full filesystem lifecycle.
    fs.init_root(1).expect("init_root");

    fs.mkdir("/data", None).expect("mkdir /data");
    let dir_settings = DirSettings {
        pool_id: Some(1),
        default_protection: Some(FsProtectionSpec::default_r3()),
        compression: Some(CompressionMode::Lz4),
        ..Default::default()
    };
    fs.set_dir_settings("/data", dir_settings)
        .expect("set_dir_settings /data");

    fs.mkdir("/data/sub", None).expect("mkdir /data/sub");
    let inherited = fs
        .get_dir_settings("/data/sub")
        .expect("get_dir_settings /data/sub");
    assert_eq!(inherited.pool_id, Some(1));
    assert_eq!(inherited.compression, CompressionMode::Lz4);

    fs.create("/data/sub/hello.txt", None)
        .expect("create /data/sub/hello.txt");
    let p1 = b"hello morze ";
    let p2 = b"distributed fs!";
    let sz1 = fs
        .write_append("/data/sub/hello.txt", p1)
        .expect("write_append 1");
    assert_eq!(sz1, p1.len() as u64);
    let sz2 = fs
        .write_append("/data/sub/hello.txt", p2)
        .expect("write_append 2");
    assert_eq!(sz2, (p1.len() + p2.len()) as u64);

    let expected = [p1.as_slice(), p2.as_slice()].concat();
    let got = fs
        .read_file("/data/sub/hello.txt")
        .expect("read_file before split");
    assert_eq!(got, expected);

    fs.seal_file("/data/sub/hello.txt").expect("seal_file");

    // 6. Split /data/sub into shard 2 and verify cross-delegation read_file.
    fs.split_dir("/data/sub", 2).expect("split_dir /data/sub");
    let shards = fs.list_shards().expect("list_shards");
    assert!(
        shards.iter().any(|s| s.shard_id == 2),
        "expected shard 2 in shard table: {shards:?}"
    );

    let got_after_split = fs
        .read_file("/data/sub/hello.txt")
        .expect("cross-delegation read_file");
    assert_eq!(got_after_split, expected);

    // 7. Merge shard 2 back into /data/sub.
    fs.merge_shard("/data", "sub", 2).expect("merge_shard");
    let got_after_merge = fs
        .read_file("/data/sub/hello.txt")
        .expect("read_file after merge");
    assert_eq!(got_after_merge, expected);

    // 8. Verify fsck is clean.
    let report = fs.fsck().expect("fsck");
    assert!(report.is_clean(), "fsck reported issues: {report:?}");

    lfs2.join();
    lfs1.join();
    drop(snodes);
    cnode_handle.stop();
    let _ = cnode_handle.join();
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn e2e_fsck_gc_reclaims_stranded_chunks() {
    use lfsnode::fsck::FsckIssue;
    use morze_snode_client::SnodeClient;

    let snode_bin = bin_path("snode");
    assert!(
        snode_bin.exists(),
        "build snode release binary first: {}",
        snode_bin.display()
    );

    let tmp_dir = std::env::temp_dir().join(format!("morze_fs_gc_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    // 1. Spawn 1 CnodeServer.
    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0xF56C_0001_0002_0003,
        peers: vec![AnchorPeer {
            id: 1,
            addr: format!("127.0.0.1:{cnode_port}"),
        }],
        auth_token: None,
    };
    let anchor_path = tmp_dir.join("anchor.json");
    anchor.save(&anchor_path).expect("save anchor.json");

    let cnode_addr: SocketAddr = anchor.peers[0].addr.parse().unwrap();
    let mut cnode_handle = CnodeServer::spawn(CnodeConfig::new(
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

    // 2. Spawn 3 RAM-backed snode processes across 3 racks.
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

    // 3. Create pool 1 (Replicate 3/2, rack domain).
    let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let policy = PoolPolicy {
        device_class: None,
        failure_domain_level: "rack".to_string(),
        flush_policy: FlushPolicy::Fsync,
        default_protection: rep32.clone(),
        allowed_protections: vec![rep32.clone()],
        max_bytes: None,
        domain_constraints: Vec::new(),
        is_meta: false,
    };
    cnode_client
        .create_pool(1, "fs-gc-pool".to_string(), policy, 64)
        .expect("create pool 1");

    // 4. Spawn 1 LfsServer instance.
    let lfs1_addr: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let mut lfs1 = LfsServer::spawn(LfsConfig::new(1, anchor.clone(), lfs1_addr))
        .expect("spawn lfsnode 1");

    let mut fs = FsClient::from_anchor(&anchor).expect("fs client");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(nodes) = fs.discover_nodes() {
            if nodes.len() == 1 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "lfsnode did not register");
        std::thread::sleep(Duration::from_millis(50));
    }

    // 5. Write a live file /keep.bin via FsClient.
    fs.init_root(1).expect("init_root");
    fs.create("/keep.bin", None).expect("create /keep.bin");
    let live_payload = b"keep this live file intact across fsck gc!";
    let written = fs
        .write_append("/keep.bin", live_payload)
        .expect("write_append /keep.bin");
    assert_eq!(written, live_payload.len() as u64);

    // 6. Strand an orphan chunk directly on snode via put_replicated.
    let mut snode = SnodeClient::from_anchor(&anchor).expect("snode client");
    snode.refresh_map().expect("refresh map");
    let orphan_chunk_id: u128 = 0xDEAD_BEEF_0000_0001;
    let acked = snode
        .put_replicated(1, orphan_chunk_id, b"stranded orphan payload", &rep32)
        .expect("put_replicated orphan");
    assert!(acked >= 2);

    // 7. Confirm fs.fsck() reports the leaked chunk.
    let first_report = fs.fsck().expect("first fsck");
    let saw_orphan = first_report.issues.iter().any(|issue| {
        matches!(
            *issue,
            FsckIssue::LeakedDataChunk { pool_id: 1, chunk_id }
            | FsckIssue::LeakedMetaChunk { pool_id: 1, chunk_id }
            if chunk_id == orphan_chunk_id
        )
    });
    assert!(
        saw_orphan,
        "expected fsck to report orphan chunk {orphan_chunk_id:#x}, got: {first_report:?}"
    );

    // 8. Run two-pass gc_leaked_chunks and assert reclaimed >= 1.
    let reclaimed = fs
        .gc_leaked_chunks(&first_report, Duration::from_millis(50))
        .expect("gc_leaked_chunks");
    assert!(
        reclaimed >= 1,
        "expected reclaimed >= 1, got {reclaimed}"
    );

    // 9. Confirm subsequent fsck reports 0 issues and /keep.bin reads back intact.
    let after_report = fs.fsck().expect("fsck after gc");
    assert!(
        after_report.is_clean(),
        "expected clean fsck after gc, got: {after_report:?}"
    );
    let got = fs.read_file("/keep.bin").expect("read_file /keep.bin");
    assert_eq!(got, live_payload);

    lfs1.join();
    drop(snodes);
    cnode_handle.stop();
    let _ = cnode_handle.join();
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn e2e_fs_client_pool_concurrent_cached_reads() {
    use std::sync::Arc;
    use morze_fs_client::{FsClientError, FsClientPool};

    let snode_bin = bin_path("snode");
    assert!(
        snode_bin.exists(),
        "build snode release binary first: {}",
        snode_bin.display()
    );

    let tmp_dir = std::env::temp_dir().join(format!("morze_fs_pool_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    // 1. Spawn 1 CnodeServer.
    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0xF570_0001_0002_0003,
        peers: vec![AnchorPeer {
            id: 1,
            addr: format!("127.0.0.1:{cnode_port}"),
        }],
        auth_token: None,
    };
    let anchor_path = tmp_dir.join("anchor.json");
    anchor.save(&anchor_path).expect("save anchor.json");

    let cnode_addr: SocketAddr = anchor.peers[0].addr.parse().unwrap();
    let mut cnode_handle = CnodeServer::spawn(CnodeConfig::new(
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

    // 2. Spawn 3 RAM-backed snode processes across 3 racks.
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

    // 3. Create pool 1 (Replicate 3/2, rack domain).
    let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let policy = PoolPolicy {
        device_class: None,
        failure_domain_level: "rack".to_string(),
        flush_policy: FlushPolicy::Fsync,
        default_protection: rep32.clone(),
        allowed_protections: vec![rep32],
        max_bytes: None,
        domain_constraints: Vec::new(),
        is_meta: false,
    };
    cnode_client
        .create_pool(1, "fs-pool-cache".to_string(), policy, 64)
        .expect("create pool 1");

    // 4. Spawn 1 LfsServer instance.
    let lfs1_addr: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let mut lfs1 = LfsServer::spawn(LfsConfig::new(1, anchor.clone(), lfs1_addr))
        .expect("spawn lfsnode 1");

    let pool = Arc::new(FsClientPool::from_anchor(anchor.clone(), 4));
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(nodes) = pool.with_client(|c| c.discover_nodes()) {
            if nodes.len() == 1 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "lfsnode did not register");
        std::thread::sleep(Duration::from_millis(50));
    }

    pool.with_client(|c| c.init_root(1)).expect("init_root");

    // 5. Write initial file and prime cache.
    let payload: Vec<u8> = (0..4096usize).map(|i| (i % 251) as u8).collect();
    let written = pool
        .put_file("/cached.bin", &payload, None)
        .expect("put_file /cached.bin");
    assert_eq!(written, payload.len() as u64);

    let full = pool
        .read_range_cached("/cached.bin", 0, payload.len())
        .expect("prime cached read");
    assert_eq!(full, payload);

    // 6. 4 concurrent threads reading overlapping slices through the cached pool.
    let mut handles = Vec::new();
    for tid in 0..4usize {
        let pool_c = Arc::clone(&pool);
        let expected = payload.clone();
        handles.push(std::thread::spawn(move || {
            for iter in 0..8usize {
                let off = ((tid * 512 + iter * 137) % (expected.len() - 256)) as u64;
                let len = 256usize;
                let got = pool_c
                    .read_range_cached("/cached.bin", off, len)
                    .expect("concurrent read_range_cached");
                assert_eq!(got, &expected[off as usize..off as usize + len]);
            }
        }));
    }
    for h in handles {
        h.join().expect("reader thread panicked");
    }

    // 7. Verify cache invalidation on unlink.
    pool.unlink("/cached.bin").expect("unlink /cached.bin");
    match pool.read_range_cached("/cached.bin", 0, 16) {
        Err(FsClientError::NotFound(_)) => {}
        other => panic!("expected NotFound after unlink, got {other:?}"),
    }

    // 8. Verify cache invalidation and fresh data after put_file.
    let updated = b"freshly replaced payload after unlink".to_vec();
    pool.put_file("/cached.bin", &updated, None)
        .expect("put_file updated /cached.bin");
    let got_updated = pool
        .read_range_cached("/cached.bin", 0, updated.len())
        .expect("read updated /cached.bin");
    assert_eq!(got_updated, updated);

    // Overwrite in place and verify cache invalidates stale extents.
    let replaced = b"second overwrite payload!".to_vec();
    pool.put_file("/cached.bin", &replaced, None)
        .expect("put_file replaced /cached.bin");
    let got_replaced = pool
        .read_range_cached("/cached.bin", 0, replaced.len())
        .expect("read replaced /cached.bin");
    assert_eq!(got_replaced, replaced);

    lfs1.join();
    drop(snodes);
    cnode_handle.stop();
    let _ = cnode_handle.join();
    let _ = std::fs::remove_dir_all(&tmp_dir);
}
