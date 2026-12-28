//! Live integration tests for `AsyncCnodeClient`, `CnodeFiberReactor`, and
//! (`feature = "tokio"`) `TokioCnodeClient` against a real in-process `CnodeServer`.

use std::net::{SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cnode::map::{CnodeCommand, PoolPolicy, ProtectionSpec};
use cnode::wire::{Anchor, AnchorPeer};
use cnode_server::node::{CnodeConfig, CnodeHandle, CnodeServer};
use morze_cnode_client::{
    cnode_get_map, cnode_propose, cnode_status, AsyncCnodeClient, CnodeClient, CnodeCompletion,
    CnodeFiberReactor, CnodeOp, CnodeOutcome,
};

static TEST_SEQ: AtomicU64 = AtomicU64::new(1);

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis() as u64
}

fn free_udp_addr() -> SocketAddr {
    let sock = UdpSocket::bind("127.0.0.1:0").expect("bind ephemeral udp");
    sock.local_addr().expect("local addr")
}

fn start_cnode(label: &str) -> (CnodeHandle, SocketAddr, std::path::PathBuf) {
    let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let data_dir = std::env::temp_dir().join(format!(
        "morze-cnode-client-{}-{}-{seq}",
        std::process::id(),
        label
    ));
    let _ = std::fs::remove_dir_all(&data_dir);
    std::fs::create_dir_all(&data_dir).expect("mkdir");
    let rpc_addr = free_udp_addr();
    let anchor = Anchor {
        cluster_uuid: 0xC40D_E000_0000_0000u128 + seq as u128,
        peers: vec![AnchorPeer {
            id: 1,
            addr: rpc_addr.to_string(),
        }],
        auth_token: None,
    };
    let db_path = data_dir.join("cnode-1.redb");
    let handle =
        CnodeServer::spawn(CnodeConfig::new(1, anchor.clone(), db_path, rpc_addr))
            .expect("spawn cnode");

    let mut probe = CnodeClient::from_anchor(&anchor).expect("probe cnode client");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(st) = probe.status() {
            if st.leader_id != 0 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "cnode failed to elect leader");
        std::thread::sleep(Duration::from_millis(20));
    }
    (handle, rpc_addr, data_dir)
}

fn single_replica_policy() -> PoolPolicy {
    let spec = ProtectionSpec::Replicate { n: 1, w: 1 };
    PoolPolicy {
        device_class: None,
        failure_domain_level: "rack".to_string(),
        flush_policy: diskio::FlushPolicy::Fsync,
        default_protection: spec,
        allowed_protections: vec![spec],
        max_bytes: None,
        domain_constraints: Vec::new(),
        is_meta: false,
    }
}

#[test]
fn async_cnode_and_fiber_reactor_live() {
    let (handle, rpc_addr, data_dir) = start_cnode("fiber");

    // 1. Direct AsyncCnodeClient poll loop.
    let mut client = AsyncCnodeClient::new_iouring(vec![rpc_addr]).expect("async cnode");
    let id = client.submit(CnodeOp::Status, now_ms());
    let mut done = Vec::<CnodeCompletion>::new();
    let start = now_ms();
    while done.is_empty() && now_ms().saturating_sub(start) < 5_000 {
        client.poll_into(now_ms(), &mut done);
        if done.is_empty() {
            std::thread::sleep(Duration::from_millis(2));
        }
    }
    assert_eq!(done.len(), 1);
    assert_eq!(done[0].op_id, id);
    match &done[0].outcome {
        CnodeOutcome::Status(s) => assert_eq!(s.node_id, 1),
        other => panic!("expected Status, got {other:?}"),
    }

    // 2. CnodeFiberReactor driving status -> propose -> get_map.
    let mut reactor = CnodeFiberReactor::new(vec![rpc_addr]).expect("fiber reactor");
    let ok = Arc::new(AtomicBool::new(false));
    let ok_c = Arc::clone(&ok);
    reactor.spawn(move |api| {
        let s = cnode_status(api).expect("status");
        assert_eq!(s.node_id, 1);
        let epoch = cnode_propose(
            api,
            CnodeCommand::CreatePool {
                pool_id: 7,
                name: "meta".to_string(),
                pg_count: 4,
                policy: single_replica_policy(),
            },
        )
        .expect("propose create pool");
        assert!(epoch >= 1);
        let map = cnode_get_map(api, 0).expect("get map");
        assert!(map.pools.contains_key(&7));
        ok_c.store(true, Ordering::Release);
    });

    let start = now_ms();
    while reactor.has_live_fibers() && now_ms().saturating_sub(start) < 5_000 {
        reactor.step(now_ms());
        if reactor.has_live_fibers() {
            std::thread::sleep(Duration::from_millis(2));
        }
    }
    assert!(!reactor.has_live_fibers());
    assert!(ok.load(Ordering::Acquire));

    handle.stop();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[cfg(feature = "tokio")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_cnode_client_live() {
    let (handle, rpc_addr, data_dir) = start_cnode("tokio");

    let client = morze_cnode_client::TokioCnodeClient::from_peers(vec![rpc_addr])
        .await
        .expect("tokio cnode");
    let status = client.status().await.expect("status");
    assert_eq!(status.node_id, 1);

    let epoch = client
        .propose(CnodeCommand::CreatePool {
            pool_id: 9,
            name: "async-pool".to_string(),
            pg_count: 4,
            policy: single_replica_policy(),
        })
        .await
        .expect("propose");
    assert!(epoch >= 1);

    let map = client.get_map(0).await.expect("get_map");
    assert!(map.pools.contains_key(&9));

    drop(client);
    handle.stop();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn cnode_client_auth_token_handshake_enforced() {
    let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let data_dir = std::env::temp_dir().join(format!(
        "morze-cnode-client-auth-{}-{seq}",
        std::process::id(),
    ));
    let _ = std::fs::remove_dir_all(&data_dir);
    std::fs::create_dir_all(&data_dir).expect("mkdir");
    let rpc_addr = free_udp_addr();
    let anchor = Anchor {
        cluster_uuid: 0xC40D_EAAA_0000_0000u128 + seq as u128,
        peers: vec![AnchorPeer {
            id: 1,
            addr: rpc_addr.to_string(),
        }],
        auth_token: Some("cluster-secret-token".to_string()),
    };
    let db_path = data_dir.join("cnode-1.redb");
    let handle =
        CnodeServer::spawn(CnodeConfig::new(1, anchor.clone(), db_path, rpc_addr))
            .expect("spawn auth cnode");

    // Matching token from anchor succeeds.
    let mut authed = CnodeClient::from_anchor(&anchor).expect("authed client");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(st) = authed.status() {
            assert_eq!(st.node_id, 1);
            if st.leader_id != 0 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "auth cnode failed to elect leader");
        std::thread::sleep(Duration::from_millis(20));
    }

    // Missing token fails to handshake.
    let mut no_auth = CnodeClient::from_peers(vec![rpc_addr])
        .expect("no-auth client")
        .with_timeout_ms(400);
    assert!(
        no_auth.status().is_err(),
        "client without auth_token must fail handshake against authenticated cnode"
    );

    // Wrong token fails to handshake.
    let mut bad_auth = CnodeClient::from_peers_with_auth(
        vec![rpc_addr],
        Some(b"wrong-token".to_vec()),
    )
    .expect("bad-auth client")
    .with_timeout_ms(400);
    assert!(
        bad_auth.status().is_err(),
        "client with wrong auth_token must fail handshake against authenticated cnode"
    );

    handle.stop();
    let _ = std::fs::remove_dir_all(&data_dir);
}
