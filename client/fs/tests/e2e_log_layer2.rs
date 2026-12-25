//! End-to-end test for `morze-log` Layer 2 (`lfsnode` manifest via `LfsManifestStore`).

use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode_server::node::{CnodeConfig, CnodeServer};
use cnode::wire::{Anchor, AnchorPeer};
use diskio::FlushPolicy;
use lfsnode::server::{LfsConfig, LfsServer};
use morze_cnode_client::CnodeClient;
use morze_fs_client::{FsClient, LfsManifestStore};
use morze_log::{LogConfig, LogReader, LogWriter, SnodeLogStore, DEFAULT_MAX_RPC_BYTES};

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
    snodes: ChildGuard,
    lfs: Option<lfsnode::server::LfsHandle>,
    cnode: Option<cnode_server::node::CnodeHandle>,
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        if let Some(mut lfs) = self.lfs.take() {
            lfs.join();
        }
        self.snodes.0.iter_mut().for_each(|c| {
            let _ = c.kill();
            let _ = c.wait();
        });
        if let Some(mut cnode) = self.cnode.take() {
            cnode.stop();
            let _ = cnode.join();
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

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn spawn_cluster(tag: &str) -> TestCluster {
    let snode_bin = bin_path("snode");
    assert!(
        snode_bin.exists(),
        "build snode release binary first: {}",
        snode_bin.display()
    );

    let tmp_dir = std::env::temp_dir().join(format!(
        "morze_log_layer2_e2e_{tag}_{}_{}",
        std::process::id(),
        now_ms()
    ));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0x1060_0001_0002_0004,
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
    let rep33 = ProtectionSpec::Replicate { n: 3, w: 3 };
    let policy = PoolPolicy {
        device_class: None,
        failure_domain_level: "rack".to_string(),
        flush_policy: FlushPolicy::Fsync,
        default_protection: rep32.clone(),
        allowed_protections: vec![rep32, rep33],
        max_bytes: None,
        domain_constraints: Vec::new(),
        is_meta: false,
    };
    cnode_client
        .create_pool(1, "log-pool".to_string(), policy, 64)
        .expect("create pool 1");

    let lfs_addr: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let handle =
        LfsServer::spawn(LfsConfig::new(1, anchor.clone(), lfs_addr)).expect("spawn lfsnode");
    let mut fs = FsClient::from_anchor(&anchor).expect("fs client");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(nodes) = fs.discover_nodes() {
            if !nodes.is_empty() {
                break;
            }
        }
        assert!(Instant::now() < deadline, "lfsnode failed to register");
        std::thread::sleep(Duration::from_millis(50));
    }
    fs.init_root(1).expect("init_root");

    TestCluster {
        tmp_dir,
        anchor,
        snodes,
        lfs: Some(handle),
        cnode: Some(cnode),
    }
}

#[test]
fn e2e_layer2_lfs_manifest_log() {
    let cluster = spawn_cluster("layer2");
    let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };

    let mut fs = FsClient::from_anchor(&cluster.anchor).expect("fs client");
    fs.mkdir("/s3", None).expect("mkdir /s3");

    let mut manifest_store = LfsManifestStore::new(fs, "/s3", 701);
    let mut chunk_store =
        SnodeLogStore::from_anchor(&cluster.anchor, rep32.clone()).expect("snode chunk store");

    let cfg = LogConfig {
        pool_id: 1,
        protection: rep32.clone(),
        max_segment_bytes: 1024,
        max_rpc_bytes: DEFAULT_MAX_RPC_BYTES,
    };

    let mut writer = LogWriter::open(
        "bucket-wal",
        701,
        cfg.clone(),
        30_000,
        now_ms(),
        &mut manifest_store,
        &mut chunk_store,
    )
    .expect("open layer2 writer");

    let lsn0 = writer
        .append(b"single-0", &mut manifest_store, &mut chunk_store)
        .expect("single append");
    assert_eq!(lsn0, 0);

    let batch: Vec<&[u8]> = vec![b"batch-1", b"batch-2", b"batch-3", b"batch-4"];
    let (first, last) = writer
        .append_batch(&batch, &mut manifest_store, &mut chunk_store)
        .expect("append_batch");
    assert_eq!((first, last), (1, 4));

    let closed_manifest = writer
        .close(&mut manifest_store, &mut chunk_store)
        .expect("close layer2 writer");
    assert!(closed_manifest.segments.iter().all(|s| s.sealed));

    // Cold reopen with a brand-new FsClient + LfsManifestStore + SnodeLogStore.
    let fs2 = FsClient::from_anchor(&cluster.anchor).expect("fs2 client");
    let mut manifest_store2 = LfsManifestStore::new(fs2, "/s3", 701);
    let mut chunk_store2 =
        SnodeLogStore::from_anchor(&cluster.anchor, rep32).expect("snode chunk store 2");

    let mut writer2 = LogWriter::open(
        "bucket-wal",
        701,
        cfg,
        30_000,
        now_ms(),
        &mut manifest_store2,
        &mut chunk_store2,
    )
    .expect("cold reopen writer2");
    assert_eq!(writer2.next_lsn(), 5);

    let lsn5 = writer2
        .append(b"after-reopen-5", &mut manifest_store2, &mut chunk_store2)
        .expect("append after reopen");
    assert_eq!(lsn5, 5);
    let _ = writer2
        .close(&mut manifest_store2, &mut chunk_store2)
        .expect("close writer2");

    let reader =
        LogReader::open("bucket-wal", DEFAULT_MAX_RPC_BYTES, &manifest_store2).expect("open reader");
    let records = reader
        .read_from(0, 100, &chunk_store2)
        .expect("read_from 0");
    let expected: Vec<&[u8]> = vec![
        b"single-0",
        b"batch-1",
        b"batch-2",
        b"batch-3",
        b"batch-4",
        b"after-reopen-5",
    ];
    assert_eq!(records.len(), expected.len());
    for (i, rec) in records.iter().enumerate() {
        assert_eq!(rec.lsn, i as u64);
        assert_eq!(rec.payload, expected[i]);
    }

    // Verify lfsnode filesystem consistency is clean.
    let report = manifest_store2.fs_mut().fsck().expect("fsck");
    assert!(
        report.is_clean(),
        "expected clean fsck report, got {report:?}"
    );
}
