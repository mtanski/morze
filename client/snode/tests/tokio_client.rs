//! Live integration tests for `TokioSnodeClient` (`feature = "tokio"`)
//! and end-to-end session authentication across all client surfaces against
//! real `CnodeServer` and `snode --mem` processes.

#![cfg(feature = "tokio")]

use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode::wire::{Anchor, AnchorPeer};
use cnode_server::node::{CnodeConfig, CnodeHandle, CnodeServer};
use diskio::FlushPolicy;
use morze_client_core::now_ms;
use morze_cnode_client::CnodeClient;
use morze_snode_client::{
    snode_get, snode_put, AsyncSnodeClient, AsyncSnodeCompletion, AsyncSnodeOutcome, SnodeClient,
    SnodeFiberReactor, TokioSnodeClient,
};
use tempfile::TempDir;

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

fn setup_cluster(auth_token: Option<&str>) -> (TempDir, CnodeHandle, Anchor, ChildGuard, ProtectionSpec) {
    let snode_bin = bin_path("snode");
    assert!(
        snode_bin.exists(),
        "build snode binary first: {}",
        snode_bin.display()
    );
    let tmp_dir = TempDir::new().expect("create tempdir");

    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0x70C1_0001_CAFE_BABE,
        peers: vec![AnchorPeer {
            id: 1,
            addr: format!("127.0.0.1:{cnode_port}"),
            raft_secret: None,
        }],
        auth_token: auth_token.map(str::to_string),
        raft_token: None,
    };
    let anchor_path = tmp_dir.path().join("anchor.json");
    anchor.save(&anchor_path).expect("save anchor.json");

    let bind_addr: SocketAddr = anchor.peers[0].addr.parse().unwrap();
    let db_path = tmp_dir.path().join("cnode-1.redb");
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

    let _sync = SnodeClient::from_anchor(&anchor).expect("sync snode client");

    (tmp_dir, cnode, anchor, snodes, prot)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_snode_client_put_get_append_seal_delete_live() {
    let (_tmp_dir, cnode, anchor, snodes, prot) = setup_cluster(None);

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
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authenticated_anchor_works_across_all_clients() {
    let (_tmp_dir, cnode, anchor, snodes, prot) = setup_cluster(Some("test-shared-secret"));

    // 1. Sync SnodeClient.
    let mut sync_client = SnodeClient::from_anchor(&anchor).expect("sync client");
    sync_client
        .put_replicated(1, 0xA001, b"sync-auth", &prot)
        .expect("sync put");
    assert_eq!(
        sync_client.get_replicated(1, 0xA001, &prot).expect("sync get"),
        b"sync-auth"
    );

    // 2. AsyncSnodeClient.
    let mut async_client = AsyncSnodeClient::from_anchor(&anchor)
        .expect("async client")
        .with_timeout_ms(1_500);
    let put_op = async_client
        .submit_put_protected(1, 0xA002, b"async-auth", &prot, now_ms())
        .expect("async submit put");
    let mut completions: Vec<AsyncSnodeCompletion> = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while completions.is_empty() {
        async_client.poll_into(now_ms(), &mut completions);
        if completions.is_empty() {
            assert!(Instant::now() < deadline, "timed out waiting for async put");
            std::thread::yield_now();
        }
    }
    assert_eq!(completions[0].op_id, put_op);
    assert!(matches!(
        completions[0].outcome,
        AsyncSnodeOutcome::PutOk { .. }
    ));

    let get_op = async_client
        .submit_get_protected(1, 0xA002, &prot, now_ms())
        .expect("async submit get");
    completions.clear();
    let deadline = Instant::now() + Duration::from_secs(5);
    while completions.is_empty() {
        async_client.poll_into(now_ms(), &mut completions);
        if completions.is_empty() {
            assert!(Instant::now() < deadline, "timed out waiting for async get");
            std::thread::yield_now();
        }
    }
    assert_eq!(completions[0].op_id, get_op);
    match &completions[0].outcome {
        AsyncSnodeOutcome::GetOk { data } => assert_eq!(data, b"async-auth"),
        other => panic!("expected GetOk, got {other:?}"),
    }

    // 3. SnodeFiberReactor.
    let mut fiber_reactor: SnodeFiberReactor<Result<Vec<u8>, morze_snode_client::SnodeClientError>> =
        SnodeFiberReactor::from_anchor(&anchor).expect("fiber reactor");
    fiber_reactor.spawn(
        move |api| {
            snode_put(api, 1, 0xA003, b"fiber-auth".to_vec(), prot)?;
            snode_get(api, 1, 0xA003, prot)
        },
        now_ms(),
    );
    let mut fiber_done = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while fiber_done.is_empty() {
        fiber_reactor.drive_once(now_ms());
        fiber_reactor.drain_finished(&mut fiber_done);
        if fiber_done.is_empty() {
            assert!(Instant::now() < deadline, "timed out waiting for fiber auth");
            std::thread::yield_now();
        }
    }
    assert_eq!(
        fiber_done.pop().unwrap().expect("fiber auth ok"),
        b"fiber-auth"
    );

    // 4. TokioSnodeClient.
    let tokio_client = TokioSnodeClient::from_anchor(&anchor)
        .await
        .expect("tokio client");
    tokio_client
        .put(1, 0xA004, b"tokio-auth".to_vec(), prot)
        .await
        .expect("tokio put");
    assert_eq!(
        tokio_client.get(1, 0xA004, prot).await.expect("tokio get"),
        b"tokio-auth"
    );

    drop(tokio_client);
    drop(snodes);
    cnode.stop();
}
