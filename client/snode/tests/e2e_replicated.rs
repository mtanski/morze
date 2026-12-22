//! End-to-end 3-cnode + 3-snode replicated failover test.
//!
//! Spawns 3 real `CnodeServer`s and 3 real `snode` binaries (`--mem`) with an
//! authenticated anchor, verifies auto-registration, pool creation, replicated
//! PUT/GET/APPEND/SEAL/DELETE via `SnodeClient`, kills 1 `snode`, verifies
//! `2/3` quorum survival, and invokes the real `morze-ctl` CLI binary against
//! the live cluster.

use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode::wire::{Anchor, AnchorPeer};
use cnode_server::node::{CnodeHandle, CnodeServer};
use diskio::FlushPolicy;
use morze_cnode_client::CnodeClient;
use morze_snode_client::{SnodeClient, SnodeClientError, CODE_OFFSET_MISMATCH, CODE_SEALED};
use tempfile::TempDir;

const TEST_AUTH_TOKEN: &str = "e2e-test-token-0123456789abcdef";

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
    let (primary, fallback) = if cfg!(debug_assertions) {
        (
            repo_root.join("target").join("debug").join(name),
            repo_root.join("target").join("release").join(name),
        )
    } else {
        (
            repo_root.join("target").join("release").join(name),
            repo_root.join("target").join("debug").join(name),
        )
    };
    if primary.exists() {
        return primary;
    }
    fallback
}

#[test]
fn e2e_3x3_replicated_put_get_and_snode_failover() {
    let snode_bin = bin_path("snode");
    let ctl_bin = bin_path("morze-ctl");
    assert!(
        snode_bin.exists(),
        "build snode binary first: {}",
        snode_bin.display()
    );
    assert!(
        ctl_bin.exists(),
        "build morze-ctl binary first: {}",
        ctl_bin.display()
    );

    let tmp_dir = TempDir::new().expect("create tempdir");

    // 1. Spawn 3 real CnodeServers on loopback with auth enabled.
    let cnode_ports = [free_udp_port(), free_udp_port(), free_udp_port()];
    let anchor = Anchor {
        cluster_uuid: 0xDEAD_BEEF_CAFE_BABE,
        peers: vec![
            AnchorPeer {
                id: 1,
                addr: format!("127.0.0.1:{}", cnode_ports[0]),
                raft_secret: None,
            },
            AnchorPeer {
                id: 2,
                addr: format!("127.0.0.1:{}", cnode_ports[1]),
                raft_secret: None,
            },
            AnchorPeer {
                id: 3,
                addr: format!("127.0.0.1:{}", cnode_ports[2]),
                raft_secret: None,
            },
        ],
        auth_token: Some(TEST_AUTH_TOKEN.to_string()),
        raft_token: None,
    };
    let anchor_path = tmp_dir.path().join("anchor.json");
    anchor.save(&anchor_path).expect("save anchor.json");

    let mut cnodes: Vec<CnodeHandle> = Vec::new();
    for peer in &anchor.peers {
        let bind_addr: SocketAddr = peer.addr.parse().unwrap();
        let db_path = tmp_dir.path().join(format!("cnode-{}.redb", peer.id));
        let h = CnodeServer::spawn(cnode_server::node::CnodeConfig::new(
            peer.id,
            anchor.clone(),
            db_path,
            bind_addr,
        ))
        .expect("spawn CnodeServer");
        cnodes.push(h);
    }

    // Wait for leader election.
    let mut cnode_client = CnodeClient::from_anchor(&anchor).expect("cnode client");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(st) = cnode_client.status() {
            if st.leader_id != 0 {
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "cnode cluster failed to elect leader"
        );
        std::thread::sleep(Duration::from_millis(50));
    }

    // 2. Spawn 3 real snode processes (--mem) across 3 racks.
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

    // Wait until all 3 snodes have registered with cnode.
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

    // 3. Create pool 1 (Replicate 3/2, also allowing 3/3, rack domain).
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
        .create_pool(1, "default".to_string(), policy, 64)
        .expect("create pool 1");

    // 4. Replicated PUT / GET / APPEND / SEAL / DELETE via SnodeClient.
    let mut snode_client = SnodeClient::from_anchor(&anchor).expect("snode client");
    snode_client.refresh_map().expect("refresh map");

    let payload = b"hello replicated morze cluster!".to_vec();
    let acks = snode_client
        .put_replicated(1, 42, &payload, &rep32)
        .expect("put_replicated chunk 42");
    assert!(acks >= 2, "expected quorum >= 2, got {acks}");

    let got = snode_client
        .get_replicated(1, 42, &rep32)
        .expect("get_replicated chunk 42");
    assert_eq!(got, payload);

    // 4b. Smoke-test real morze-ctl CLI against the healthy 3-node cluster.
    let out = Command::new(&ctl_bin)
        .args([
            "--anchor",
            anchor_path.to_str().unwrap(),
            "--json",
            "status",
        ])
        .output()
        .expect("run morze-ctl status");
    assert!(out.status.success(), "morze-ctl status failed: {out:?}");
    let status_json: serde_json::Value = serde_json::from_slice(&out.stdout).expect("parse json");
    assert_eq!(status_json["nodes"].as_u64(), Some(3));
    assert_eq!(status_json["pools"].as_u64(), Some(1));

    let out_place = Command::new(&ctl_bin)
        .args([
            "--anchor",
            anchor_path.to_str().unwrap(),
            "place",
            "--pool",
            "1",
            "--chunk",
            "42",
        ])
        .output()
        .expect("run morze-ctl place");
    assert!(
        out_place.status.success(),
        "morze-ctl place failed: {out_place:?}"
    );

    // 4c. Replicated append + get + seal + error codes for both 3/2 and 3/3.
    for (idx, prot) in [rep32, rep33].iter().enumerate() {
        let chunk_id = 500 + idx as u128;
        let b1 = vec![0x11u8 + idx as u8; 4096];
        let b2 = vec![0x22u8 + idx as u8; 4096];
        let b3 = vec![0x33u8 + idx as u8; 1024];

        let len1 = snode_client
            .append_replicated(1, chunk_id, 0, &b1, prot)
            .expect("append block 1");
        assert_eq!(len1, b1.len() as u64);

        // Wrong offset must be rejected with CODE_OFFSET_MISMATCH.
        match snode_client.append_replicated(1, chunk_id, 0, &b2, prot) {
            Err(SnodeClientError::Rpc { code, .. }) => {
                assert_eq!(code, CODE_OFFSET_MISMATCH);
            }
            other => panic!("expected CODE_OFFSET_MISMATCH for {prot:?}, got {other:?}"),
        }

        let len2 = snode_client
            .append_replicated(1, chunk_id, len1, &b2, prot)
            .expect("append block 2");
        assert_eq!(len2, (b1.len() + b2.len()) as u64);

        let len3 = snode_client
            .append_replicated(1, chunk_id, len2, &b3, prot)
            .expect("append block 3");
        let total_len = (b1.len() + b2.len() + b3.len()) as u64;
        assert_eq!(len3, total_len);

        let mut expected = Vec::with_capacity(total_len as usize);
        expected.extend_from_slice(&b1);
        expected.extend_from_slice(&b2);
        expected.extend_from_slice(&b3);
        let got_appended = snode_client
            .get_replicated(1, chunk_id, prot)
            .expect("get_replicated appended chunk");
        assert_eq!(got_appended, expected);

        let final_len = snode_client
            .seal_replicated(1, chunk_id, prot)
            .expect("seal_replicated");
        assert_eq!(final_len, total_len);

        // Post-seal append must be rejected with CODE_SEALED.
        match snode_client.append_replicated(1, chunk_id, total_len, b"late", prot) {
            Err(SnodeClientError::Rpc { code, .. }) => {
                assert_eq!(code, CODE_SEALED);
            }
            other => panic!("expected CODE_SEALED for {prot:?}, got {other:?}"),
        }
    }

    // 5. Kill 1 snode and verify 2/3 quorum survival for reads & new writes.
    let mut killed = snodes.0.pop().unwrap();
    let _ = killed.kill();
    let _ = killed.wait();

    let got_after_kill = snode_client
        .get_replicated(1, 42, &rep32)
        .expect("get_replicated after killing 1 snode");
    assert_eq!(got_after_kill, payload);

    let payload2 = b"written while degraded".to_vec();
    let acks2 = snode_client
        .put_replicated(1, 99, &payload2, &rep32)
        .expect("put_replicated while degraded");
    assert!(acks2 >= 2, "expected degraded quorum >= 2, got {acks2}");

    let got2 = snode_client
        .get_replicated(1, 99, &rep32)
        .expect("get_replicated chunk 99");
    assert_eq!(got2, payload2);

    let deleted = snode_client
        .delete_replicated(1, 99, &rep32)
        .expect("delete_replicated chunk 99");
    assert!(deleted >= 2);

    drop(snodes);
    for mut h in cnodes {
        h.stop();
        h.join();
    }
}
