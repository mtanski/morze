//! Live integration tests for `CnodeClient`, `AsyncCnodeClient`,
//! `CnodeFiberReactor`, and (`feature = "tokio"`) `TokioCnodeClient` against
//! authenticated 3-node in-process `CnodeServer` clusters.

use std::net::{SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cnode::map::{CnodeCommand, PoolPolicy, ProtectionSpec};
use cnode::state::ProposeEnvelope;
use cnode::wire::{Anchor, AnchorPeer};
use cnode_server::node::{CnodeConfig, CnodeHandle, CnodeServer};
use morze_client_core::now_ms;
use morze_cnode_client::{
    cnode_get_map, cnode_propose, cnode_status, AsyncCnodeClient, CnodeClient, CnodeCompletion,
    CnodeFiberReactor, CnodeOp, CnodeOutcome,
};

static CLUSTER_SEQ: AtomicU64 = AtomicU64::new(1);

fn free_udp_addr() -> SocketAddr {
    let sock = UdpSocket::bind("127.0.0.1:0").expect("bind ephemeral udp");
    sock.local_addr().expect("local addr")
}

struct TestCluster {
    _dir: tempfile::TempDir,
    anchor: Anchor,
    addrs: Vec<SocketAddr>,
    handles: Vec<CnodeHandle>,
}

impl TestCluster {
    fn spawn_three_node(auth_token: Option<&str>) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let seq = CLUSTER_SEQ.fetch_add(1, Ordering::Relaxed);
        let addrs: Vec<SocketAddr> = (0..3).map(|_| free_udp_addr()).collect();
        let peers: Vec<AnchorPeer> = addrs
            .iter()
            .enumerate()
            .map(|(i, addr)| AnchorPeer {
                id: (i as u64) + 1,
                addr: addr.to_string(),
                raft_secret: None,
            })
            .collect();
        let anchor = Anchor {
            cluster_uuid: 0xC40D_E000_0000_0000u128 + seq as u128,
            peers,
            auth_token: auth_token.map(str::to_string),
            raft_token: None,
        };
        let mut handles = Vec::with_capacity(3);
        for (i, addr) in addrs.iter().enumerate() {
            let id = (i as u64) + 1;
            let db_path = dir.path().join(format!("cnode-{id}.redb"));
            let handle =
                CnodeServer::spawn(CnodeConfig::new(id, anchor.clone(), db_path, *addr))
                    .expect("spawn cnode");
            handles.push(handle);
        }

        let mut probe = CnodeClient::from_anchor(&anchor).expect("probe cnode client");
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let last_err = match probe.status() {
                Ok(st) if st.leader_id != 0 => break,
                Ok(st) => format!("status with leader_id=0: {st:?}"),
                Err(e) => e.to_string(),
            };
            assert!(
                Instant::now() < deadline,
                "3-node cnode cluster failed to elect leader; last_err={last_err}"
            );
            std::thread::sleep(Duration::from_millis(25));
        }

        Self {
            _dir: dir,
            anchor,
            addrs,
            handles,
        }
    }

    fn stop_all(self) {
        for handle in self.handles {
            handle.stop();
        }
    }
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
fn authenticated_three_node_cluster_sync_and_fiber_clients() {
    let cluster = TestCluster::spawn_three_node(Some("cluster-secret-token"));

    // 1. Sync CnodeClient from anchor.
    let mut sync_client = CnodeClient::from_anchor(&cluster.anchor).expect("sync client");
    let st = sync_client.status().expect("sync status");
    assert_ne!(st.leader_id, 0);
    let ep1 = sync_client
        .create_pool(1, "sync-pool".to_string(), single_replica_policy(), 4)
        .expect("sync create_pool");
    assert!(ep1 >= 1);

    // 2. Direct AsyncCnodeClient poll loop with auth token.
    let mut async_client = AsyncCnodeClient::new_iouring(cluster.addrs.clone())
        .expect("async cnode")
        .with_auth_token(Some("cluster-secret-token".to_string()));
    let id = async_client.submit(CnodeOp::Status, now_ms());
    let mut done = Vec::<CnodeCompletion>::new();
    let start = now_ms();
    while done.is_empty() && now_ms().saturating_sub(start) < 5_000 {
        async_client.poll_into(now_ms(), &mut done);
        if done.is_empty() {
            std::thread::sleep(Duration::from_millis(2));
        }
    }
    assert_eq!(done.len(), 1);
    assert_eq!(done[0].op_id, id);
    match &done[0].outcome {
        CnodeOutcome::Status(s) => assert_ne!(s.leader_id, 0),
        other => panic!("expected Status, got {other:?}"),
    }

    // 3. CnodeFiberReactor from anchor driving status -> propose -> get_map.
    let mut reactor = CnodeFiberReactor::from_anchor(&cluster.anchor).expect("fiber reactor");
    let ok = Arc::new(AtomicBool::new(false));
    let ok_c = Arc::clone(&ok);
    reactor.spawn(move |api| {
        let s = cnode_status(api).expect("fiber status");
        assert_ne!(s.leader_id, 0);
        let epoch = cnode_propose(
            api,
            CnodeCommand::CreatePool {
                pool_id: 7,
                name: "meta".to_string(),
                pg_count: 4,
                policy: single_replica_policy(),
            },
        )
        .expect("fiber propose create pool");
        assert!(epoch >= ep1);
        let map = cnode_get_map(api, 0).expect("fiber get map");
        assert!(map.pools.contains_key(&1));
        assert!(map.pools.contains_key(&7));
        ok_c.store(true, Ordering::Release);
    });

    let start = now_ms();
    while reactor.has_live_fibers() && now_ms().saturating_sub(start) < 10_000 {
        reactor.step(now_ms());
        if reactor.has_live_fibers() {
            std::thread::sleep(Duration::from_millis(2));
        }
    }
    assert!(!reactor.has_live_fibers());
    assert!(ok.load(Ordering::Acquire));

    cluster.stop_all();
}

#[cfg(feature = "tokio")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authenticated_three_node_cluster_tokio_client() {
    let cluster = TestCluster::spawn_three_node(Some("tokio-secret-token"));

    let client = morze_cnode_client::TokioCnodeClient::from_anchor(&cluster.anchor)
        .await
        .expect("tokio cnode");
    let status = client.status().await.expect("tokio status");
    assert_ne!(status.leader_id, 0);

    let epoch = client
        .propose(CnodeCommand::CreatePool {
            pool_id: 9,
            name: "async-pool".to_string(),
            pg_count: 4,
            policy: single_replica_policy(),
        })
        .await
        .expect("tokio propose");
    assert!(epoch >= 1);

    let map = client.get_map(0).await.expect("tokio get_map");
    assert!(map.pools.contains_key(&9));

    let wrong = morze_cnode_client::TokioCnodeClient::from_peers_with_auth(
        cluster.addrs.clone(),
        Some(b"wrong-token".to_vec()),
    )
    .await
    .expect("wrong tokio client");
    assert!(
        tokio::time::timeout(Duration::from_secs(3), wrong.status())
            .await
            .map_or(true, |r| r.is_err()),
        "TokioCnodeClient with wrong auth_token must fail"
    );

    drop(wrong);
    drop(client);
    cluster.stop_all();
}

#[test]
fn wrong_and_missing_auth_tokens_rejected() {
    let cluster = TestCluster::spawn_three_node(Some("cluster-secret-token"));

    // Missing token fails to handshake.
    let mut no_auth = CnodeClient::from_peers(cluster.addrs.clone())
        .expect("no-auth client")
        .with_timeout_ms(300);
    assert!(
        no_auth.status().is_err(),
        "client without auth_token must fail handshake against authenticated cnode"
    );

    // Wrong token fails to handshake.
    let mut bad_auth = CnodeClient::from_peers(cluster.addrs.clone())
        .expect("bad-auth client")
        .with_auth_token(Some("wrong-token".to_string()))
        .with_timeout_ms(300);
    assert!(
        bad_auth.status().is_err(),
        "client with wrong auth_token must fail handshake against authenticated cnode"
    );

    // Correct token via builder succeeds.
    let mut good_auth = CnodeClient::from_peers(cluster.addrs.clone())
        .expect("good-auth client")
        .with_auth_token(Some("cluster-secret-token".to_string()));
    assert_ne!(good_auth.status().expect("good auth status").leader_id, 0);

    cluster.stop_all();
}

#[test]
fn retried_propose_envelope_is_idempotent_without_pool_exists() {
    let cluster = TestCluster::spawn_three_node(Some("idemp-secret"));
    let mut client = CnodeClient::from_anchor(&cluster.anchor).expect("client");

    let env = ProposeEnvelope {
        client_id: client.client_id(),
        proposal_seq: 42,
        command: CnodeCommand::CreatePool {
            pool_id: 55,
            name: "idempotent-pool".to_string(),
            pg_count: 4,
            policy: single_replica_policy(),
        },
    };

    let epoch1 = client.propose_envelope(&env).expect("first propose");
    assert!(epoch1 >= 1);

    // Replaying the exact same envelope returns the original committed epoch
    // cleanly without returning PoolExists.
    let epoch2 = client.propose_envelope(&env).expect("replayed propose");
    assert_eq!(epoch2, epoch1);

    let map = client.get_map(0).expect("get_map");
    assert!(map.pools.contains_key(&55));

    cluster.stop_all();
}
