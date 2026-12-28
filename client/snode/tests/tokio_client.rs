//! Live integration tests for `TokioSnodeClient` (`feature = "tokio"`)
//! against real `CnodeServer` and `snode --mem` processes.

#![cfg(feature = "tokio")]

use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode::wire::{Anchor, AnchorPeer};
use cnode_server::node::{CnodeConfig, CnodeHandle, CnodeServer};
use diskio::FlushPolicy;
use morze_cnode_client::CnodeClient;
use morze_snode_client::{SnodeClient, TokioSnodeClient};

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
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir.parent().unwrap().parent().unwrap();
    repo_root.join("target").join("release").join(name)
}

fn setup_cluster(tag: &str) -> (PathBuf, CnodeHandle, Anchor, ChildGuard, ProtectionSpec) {
    let snode_bin = bin_path("snode");
    assert!(
        snode_bin.exists(),
        "build snode release binary first: {}",
        snode_bin.display()
    );
    let tmp_dir = std::env::temp_dir().join(format!("morze_tokio_{tag}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0x70C1_0001_CAFE_BABE,
        peers: vec![AnchorPeer {
            id: 1,
            addr: format!("127.0.0.1:{cnode_port}"),
        }],
        auth_token: None,
    };
    let anchor_path = tmp_dir.join("anchor.json");
    anchor.save(&anchor_path).expect("save anchor.json");

    let bind_addr: SocketAddr = anchor.peers[0].addr.parse().unwrap();
    let db_path = tmp_dir.join("cnode-1.redb");
    let cnode = CnodeServer::spawn(CnodeConfig::new(1, anchor.clone(), db_path, bind_addr))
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
        std::thread::sleep(Duration::from_millis(20));
    }

    let mut snodes = ChildGuard(Vec::new());
    for i in 1..=3u64 {
        let port = free_udp_port();
        let mut cmd = Command::new(&snode_bin);
        cmd.args([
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
        .stderr(Stdio::null());
        snodes.0.push(cmd.spawn().expect("spawn snode"));
    }

    let prot = ProtectionSpec::Replicate { n: 3, w: 2 };
    let policy = PoolPolicy {
        device_class: None,
        failure_domain_level: "rack".to_string(),
        flush_policy: FlushPolicy::Fsync,
        default_protection: prot,
        allowed_protections: vec![prot],
        max_bytes: None,
        domain_constraints: Vec::new(),
        is_meta: false,
    };

    // Wait until all 3 snodes register with cnode.
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(map) = cnode_client.get_map(0) {
            if map.nodes.len() == 3 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "snodes failed to register");
        std::thread::sleep(Duration::from_millis(50));
    }

    cnode_client
        .create_pool(1, "tokio-pool".to_string(), policy, 8)
        .expect("create pool");

    // Smoke-check sync client sees the pool before starting async test.
    let _sync = SnodeClient::from_anchor(&anchor).expect("sync snode client");

    (tmp_dir, cnode, anchor, snodes, prot)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_snode_client_put_get_append_seal_delete_live() {
    let (tmp_dir, cnode, anchor, snodes, prot) = setup_cluster("basic");

    let client = TokioSnodeClient::from_anchor(&anchor)
        .await
        .expect("tokio snode client");

    // PUT + GET + DELETE.
    let (acked, degraded) = client
        .put(1, 0x1001, b"hello-tokio-snode".to_vec(), prot)
        .await
        .expect("put");
    assert!(acked >= 2 && !degraded);

    let got = client.get(1, 0x1001, prot).await.expect("get");
    assert_eq!(got, b"hello-tokio-snode");

    let del_acked = client.delete(1, 0x1001, prot).await.expect("delete");
    assert!(del_acked >= 2);

    // APPEND + GET_RANGE + SEAL.
    let (len1, _) = client
        .append(1, 0x2002, 0, b"alpha-".to_vec(), prot)
        .await
        .expect("append 1");
    assert_eq!(len1, 6);

    let (len2, _) = client
        .append(1, 0x2002, 6, b"beta".to_vec(), prot)
        .await
        .expect("append 2");
    assert_eq!(len2, 10);

    let slice = client
        .get_range(1, 0x2002, 6, 4, prot)
        .await
        .expect("get_range");
    assert_eq!(slice, b"beta");

    let final_len = client.seal(1, 0x2002, prot).await.expect("seal");
    assert_eq!(final_len, 10);

    // Concurrent puts across tasks.
    let mut tasks = Vec::new();
    for i in 0..4u128 {
        let c = client.clone();
        tasks.push(tokio::spawn(async move {
            let payload = format!("task-{i}").into_bytes();
            let (a, _) = c.put(1, 0x3000 + i, payload.clone(), prot).await?;
            assert!(a >= 2);
            let got = c.get(1, 0x3000 + i, prot).await?;
            assert_eq!(got, payload);
            Ok::<(), morze_snode_client::SnodeClientError>(())
        }));
    }
    for t in tasks {
        t.await.expect("join").expect("task ok");
    }

    drop(client);
    drop(snodes);
    cnode.stop();
    let _ = std::fs::remove_dir_all(&tmp_dir);
}
