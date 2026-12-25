//! End-to-end EC re-encoding test:
//! 1 `CnodeServer` + 7 RAM-backed `snode` processes + 1 `LfsServer`.

use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode_server::node::{CnodeConfig, CnodeServer};
use cnode::wire::{Anchor, AnchorPeer};
use diskio::FlushPolicy;
use lfsnode::model::FsProtectionSpec;
use lfsnode::server::{LfsConfig, LfsServer};
use morze_cnode_client::CnodeClient;
use morze_fs_client::FsClient;

struct ChildGuard(Vec<Child>);

impl ChildGuard {
    fn kill_index(&mut self, idx: usize) {
        let mut child = self.0.remove(idx);
        let _ = child.kill();
        let _ = child.wait();
    }
}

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
fn e2e_ec_reencode_survives_two_snode_failures() {
    let snode_bin = bin_path("snode");
    assert!(
        snode_bin.exists(),
        "build snode release binary first: {}",
        snode_bin.display()
    );

    let tmp_dir =
        std::env::temp_dir().join(format!("morze_fs_ec_reencode_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    // 1. Spawn 1 CnodeServer.
    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0xEC52_0001_0002_0003,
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

    // 2. Spawn 7 RAM-backed snode processes across 7 racks.
    let mut snodes = ChildGuard(Vec::new());
    for i in 1..=7u64 {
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

    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Ok(map) = cnode_client.get_map(0) {
            if map.nodes.len() == 7 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "not all 7 snodes registered");
        std::thread::sleep(Duration::from_millis(100));
    }

    // 3. Create pool 1 allowing both Replicate 3/2 and EC 5+2 (stripe_unit=4096).
    let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let ec52 = ProtectionSpec::Ec {
        k: 5,
        m: 2,
        stripe_unit: 4096,
    };
    let policy = PoolPolicy {
        device_class: None,
        failure_domain_level: "rack".to_string(),
        flush_policy: FlushPolicy::Fsync,
        default_protection: rep32,
        allowed_protections: vec![rep32, ec52],
        max_bytes: None,
        domain_constraints: Vec::new(),
        is_meta: false,
    };
    cnode_client
        .create_pool(1, "fs-ec-pool".to_string(), policy, 64)
        .expect("create pool 1");

    // 4. Spawn 1 LfsServer.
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
        assert!(Instant::now() < deadline, "lfsnode failed to register");
        std::thread::sleep(Duration::from_millis(50));
    }

    // 5. Write /cold.sst as r=3.
    fs.init_root(1).expect("init_root");
    fs.create("/cold.sst", None).expect("create /cold.sst");

    let payload: Vec<u8> = (0..(50 * 1024))
        .map(|i| ((i * 31 + 7) & 0xFF) as u8)
        .collect();
    let sz = fs
        .write_append("/cold.sst", &payload)
        .expect("write_append /cold.sst");
    assert_eq!(sz, payload.len() as u64);

    let before_stat = fs.stat("/cold.sst").expect("stat before reencode");
    assert_eq!(before_stat.extents.len(), 1);
    assert_eq!(
        before_stat.extents[0].protection,
        FsProtectionSpec::Replicate { n: 3, w: 2 }
    );
    let old_chunk_id = before_stat.extents[0].chunk_id;

    // 6. Re-encode /cold.sst in-place to EC 5+2.
    fs.reencode_file("/cold.sst", ec52)
        .expect("reencode_file /cold.sst to ec52");

    let after_stat = fs.stat("/cold.sst").expect("stat after reencode");
    assert_eq!(after_stat.extents.len(), 1);
    assert_eq!(
        after_stat.extents[0].protection,
        FsProtectionSpec::Ec {
            k: 5,
            m: 2,
            stripe_unit: 4096
        }
    );
    assert_ne!(after_stat.extents[0].chunk_id, old_chunk_id);

    // Verify old replicated chunk is deleted.
    assert!(
        fs.snode_mut()
            .get_protected(1, old_chunk_id, &rep32)
            .is_err(),
        "old replicated chunk {old_chunk_id} should have been deleted"
    );

    // 7. Kill 2 snodes and verify EC 5+2 file is still fully readable.
    snodes.kill_index(6);
    snodes.kill_index(5);

    let got = fs
        .read_file("/cold.sst")
        .expect("read_file /cold.sst after killing 2 snodes");
    assert_eq!(got, payload);

    // 8. Verify fsck is clean.
    let report = fs.fsck().expect("fsck");
    assert!(report.is_clean(), "fsck reported issues: {report:?}");

    lfs1.join();
    drop(snodes);
    cnode_handle.stop();
    let _ = cnode_handle.join();
    let _ = std::fs::remove_dir_all(&tmp_dir);
}
