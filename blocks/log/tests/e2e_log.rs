//! End-to-end tests for `morze-log` Layer 1 (`cnode` + `snode`).

use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode::wire::{Anchor, AnchorPeer};
use cnode_server::node::{CnodeConfig, CnodeServer};
use diskio::FlushPolicy;
use morze_cnode_client::CnodeClient;
use morze_log::{
    CnodeManifestStore, LogChunkStore, LogConfig, LogError, LogReader, LogWriter, SnodeLogStore,
    DEFAULT_MAX_RPC_BYTES,
};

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
    cnode: Option<cnode_server::node::CnodeHandle>,
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        self.snodes.0.iter_mut().for_each(|c| {
            let _ = c.kill();
            let _ = c.wait();
        });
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
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir.parent().unwrap().parent().unwrap();
    let debug = repo_root.join("target").join("debug").join(name);
    let release = repo_root.join("target").join("release").join(name);
    match (
        std::fs::metadata(&debug).and_then(|m| m.modified()).ok(),
        std::fs::metadata(&release).and_then(|m| m.modified()).ok(),
    ) {
        (Some(d), Some(r)) if d >= r => debug,
        (Some(_), None) => debug,
        _ => release,
    }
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
        "morze_log_e2e_{tag}_{}_{}",
        std::process::id(),
        now_ms()
    ));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0x1060_0001_0002_0003,
        peers: vec![AnchorPeer {
            id: 1,
            addr: format!("127.0.0.1:{cnode_port}"),
            raft_secret: None,
        }],
        auth_token: Some("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into()),
        raft_token: None,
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
        default_protection: rep32,
        allowed_protections: vec![rep32, rep33],
        max_bytes: None,
        domain_constraints: Vec::new(),
        is_meta: false,
    };
    cnode_client
        .create_pool(1, "log-pool".to_string(), policy, 64)
        .expect("create pool 1");

    TestCluster {
        tmp_dir,
        anchor,
        snodes,
        cnode: Some(cnode),
    }
}

#[test]
fn e2e_layer1_cnode_snode_log_fencing_and_trim() {
    let cluster = spawn_cluster("layer1");
    let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let rep33 = ProtectionSpec::Replicate { n: 3, w: 3 };

    let mut manifest_store =
        CnodeManifestStore::from_anchor(&cluster.anchor).expect("cnode manifest store");
    let mut chunk_store =
        SnodeLogStore::from_anchor(&cluster.anchor, rep32).expect("snode chunk store");

    let cfg = LogConfig {
        pool_id: 1,
        protection: rep32,
        max_segment_bytes: 180,
        max_rpc_bytes: DEFAULT_MAX_RPC_BYTES,
    };

    let t0 = now_ms();
    let mut w1 = LogWriter::open(
        "wal-main",
        101,
        cfg.clone(),
        500,
        t0,
        &mut manifest_store,
        &mut chunk_store,
    )
    .expect("open writer 1");
    assert_eq!(w1.epoch(), 1);

    let mut expected: Vec<Vec<u8>> = Vec::new();
    for i in 0..8u64 {
        let payload = format!("w2-record-{i:02}-payload-bytes-0123456789").into_bytes();
        let lsn = w1
            .append(&payload, &mut manifest_store, &mut chunk_store)
            .expect("w1 W=2 append");
        assert_eq!(lsn, i);
        expected.push(payload);
    }

    w1.seal_and_roll(&mut manifest_store, &mut chunk_store)
        .expect("seal_and_roll before W=3");

    chunk_store.set_protection(rep33);
    for i in 8..13u64 {
        let payload = format!("w3-record-{i:02}-payload-bytes-9876543210").into_bytes();
        let lsn = w1
            .append(&payload, &mut manifest_store, &mut chunk_store)
            .expect("w1 W=3 append");
        assert_eq!(lsn, i);
        expected.push(payload);
    }
    assert!(
        w1.manifest().segments.len() >= 3,
        "expected rollover across multiple segments, got {}",
        w1.manifest().segments.len()
    );
    assert!(
        w1.manifest().segments.last().unwrap().byte_len > 0,
        "active segment must be non-empty before takeover seal test"
    );

    chunk_store.set_protection(rep32);
    let reader =
        LogReader::open("wal-main", DEFAULT_MAX_RPC_BYTES, &manifest_store).expect("open reader");
    let records = reader
        .read_from(0, 100, &chunk_store)
        .expect("read_from 0");
    assert_eq!(records.len(), expected.len());
    for (i, rec) in records.iter().enumerate() {
        assert_eq!(rec.lsn, i as u64);
        assert_eq!(rec.payload, expected[i]);
    }

    std::thread::sleep(Duration::from_millis(650));
    let mut w2_manifest =
        CnodeManifestStore::from_anchor(&cluster.anchor).expect("w2 manifest store");
    let mut w2_chunks =
        SnodeLogStore::from_anchor(&cluster.anchor, rep32).expect("w2 chunk store");
    let mut w2 = LogWriter::open(
        "wal-main",
        202,
        cfg,
        5_000,
        now_ms(),
        &mut w2_manifest,
        &mut w2_chunks,
    )
    .expect("open writer 2 takeover");
    assert_eq!(w2.epoch(), 2);
    assert_eq!(w2.next_lsn(), 13);

    let zombie_err = w1
        .append(b"zombie-write", &mut manifest_store, &mut chunk_store)
        .expect_err("zombie writer 1 must be sealed");
    assert_eq!(zombie_err, LogError::Sealed);

    let extra = b"w2-takeover-record".to_vec();
    let lsn = w2
        .append(&extra, &mut w2_manifest, &mut w2_chunks)
        .expect("w2 append after takeover");
    assert_eq!(lsn, 13);
    expected.push(extra);

    let oldest_seg = w2.manifest().segments[0].clone();
    assert!(oldest_seg.sealed);
    let trim_lsn = oldest_seg.end_lsn.expect("oldest sealed end_lsn") + 1;
    let removed = w2
        .trim_before(trim_lsn, &mut w2_manifest, &mut w2_chunks)
        .expect("trim_before");
    assert!(removed >= 1, "expected at least 1 trimmed segment");

    let deleted_read = w2_chunks.get_range(oldest_seg.pool_id, oldest_seg.chunk_id, 0, 64);
    assert!(
        deleted_read.is_err() || deleted_read.as_ref().is_ok_and(|b| b.is_empty()),
        "expected trimmed chunk to be deleted, got {deleted_read:?}"
    );

    let mut reader = reader;
    reader.refresh(&w2_manifest).expect("refresh reader");
    let after_trim = reader
        .read_from(trim_lsn, 100, &w2_chunks)
        .expect("read after trim");
    assert_eq!(after_trim.len(), expected.len() - trim_lsn as usize);
    for (idx, rec) in after_trim.iter().enumerate() {
        let lsn = trim_lsn + idx as u64;
        assert_eq!(rec.lsn, lsn);
        assert_eq!(rec.payload, expected[lsn as usize]);
    }

    // Verify a single record larger than 64 KiB (128 KiB) appends, replicates,
    // and reads back cleanly over shinkansen fragmented bulk RPCs.
    let large_cfg = LogConfig {
        pool_id: 1,
        protection: rep32,
        max_segment_bytes: 16 * 1024 * 1024,
        max_rpc_bytes: DEFAULT_MAX_RPC_BYTES,
    };
    let mut w_large = LogWriter::open(
        "wal-large",
        303,
        large_cfg,
        5_000,
        now_ms(),
        &mut w2_manifest,
        &mut w2_chunks,
    )
    .expect("open large-record writer");
    let big_payload = vec![0x5Au8; 128 * 1024];
    let big_lsn = w_large
        .append(&big_payload, &mut w2_manifest, &mut w2_chunks)
        .expect("append 128 KiB record");
    assert_eq!(big_lsn, 0);
    let large_reader =
        LogReader::open("wal-large", DEFAULT_MAX_RPC_BYTES, &w2_manifest).expect("open large reader");
    let got = large_reader
        .read_from(0, 10, &w2_chunks)
        .expect("read 128 KiB record");
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].payload, big_payload);
}
