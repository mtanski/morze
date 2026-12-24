//! End-to-end async EC and Uniform LRC tests for `SnodeFiberReactor` and
//! `TokioSnodeClient` against real `CnodeServer` and real `ExtentFs`
//! (`snode --device`) storage processes.

use std::net::{SocketAddr, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode::placement::place_chunk;
use cnode::wire::{Anchor, AnchorPeer};
use cnode_server::node::{CnodeConfig, CnodeHandle, CnodeServer};
use diskio::{format_extent_store, DeviceClass, ExtentFormatConfig, FlushPolicy};
use morze_client_core::now_ms;
use morze_cnode_client::CnodeClient;
use morze_snode_client::{
    snode_delete_protected, snode_get_protected, snode_get_range_protected, snode_put_protected,
    SnodeClientError, SnodeFiberReactor, CODE_NOT_FOUND,
};
#[cfg(feature = "tokio")]
use morze_snode_client::TokioSnodeClient;
use tempfile::TempDir;

struct ChildGuard(Vec<(u64, Child)>);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        for (_, mut child) in self.0.drain(..) {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn free_udp_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .expect("bind ephemeral port")
        .local_addr()
        .unwrap()
        .port()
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
    let release = repo_root.join("target").join("release").join(name);
    if release.exists() {
        return release;
    }
    repo_root.join("target").join("debug").join(name)
}

fn format_image(path: &Path) {
    format_extent_store(
        path,
        &ExtentFormatConfig {
            device_class: DeviceClass::Nvme,
            shard_count: Some(4),
            alloc_unit_bytes: 64 * 1024,
            unit_count: 64,
            shard_meta_len: 512 * 1024,
        },
    )
    .expect("format MZEX image");
}

struct ExtentCluster {
    _tmp: TempDir,
    anchor: Anchor,
    cnode: CnodeHandle,
    cnode_client: CnodeClient,
    snodes: ChildGuard,
}

impl ExtentCluster {
    fn start(node_count: u64, uuid: u128) -> Self {
        let snode_bin = bin_path("snode");
        assert!(
            snode_bin.exists(),
            "build snode binary first: {}",
            snode_bin.display()
        );
        let tmp = TempDir::new().expect("tempdir");
        let cnode_port = free_udp_port();
        let anchor = Anchor {
            cluster_uuid: uuid,
            peers: vec![AnchorPeer {
                id: 1,
                addr: format!("127.0.0.1:{cnode_port}"),
                raft_secret: None,
            }],
            auth_token: None,
            raft_token: None,
        };
        let anchor_path = tmp.path().join("anchor.json");
        anchor.save(&anchor_path).expect("save anchor");

        let bind_addr: SocketAddr = anchor.peers[0].addr.parse().unwrap();
        let cnode = CnodeServer::spawn(CnodeConfig::new(
            1,
            anchor.clone(),
            tmp.path().join("cnode.redb"),
            bind_addr,
        ))
        .expect("spawn cnode");

        let mut cnode_client = CnodeClient::from_anchor(&anchor).expect("cnode client");
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if cnode_client.status().map(|s| s.leader_id != 0).unwrap_or(false) {
                break;
            }
            assert!(Instant::now() < deadline, "cnode leader election timed out");
            thread::sleep(Duration::from_millis(50));
        }

        let mut snodes = ChildGuard(Vec::new());
        for node_id in 1..=node_count {
            let img_path = tmp.path().join(format!("snode-{node_id}.mzex"));
            format_image(&img_path);
            let port = free_udp_port();
            let child = Command::new(&snode_bin)
                .args([
                    "--bind-ip",
                    "127.0.0.1",
                    "--port",
                    &port.to_string(),
                    "--lanes",
                    "1",
                    "--device",
                    img_path.to_str().unwrap(),
                    "--cnode-anchor",
                    anchor_path.to_str().unwrap(),
                    "--node-id",
                    &node_id.to_string(),
                    "--rack",
                    &format!("rack-{node_id}"),
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn snode --device");
            snodes.0.push((node_id, child));
        }

        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Ok(map) = cnode_client.get_map(0) {
                if map.nodes.len() == node_count as usize {
                    break;
                }
            }
            assert!(Instant::now() < deadline, "extent snodes failed to register");
            thread::sleep(Duration::from_millis(100));
        }

        Self {
            _tmp: tmp,
            anchor,
            cnode,
            cnode_client,
            snodes,
        }
    }

    fn create_pool(&mut self, pool_id: u32, name: &str, prot: ProtectionSpec) {
        self.cnode_client
            .create_pool(
                pool_id,
                name.to_string(),
                PoolPolicy {
                    device_class: Some(DeviceClass::Nvme),
                    failure_domain_level: "rack".to_string(),
                    flush_policy: FlushPolicy::Fsync,
                    default_protection: prot,
                    allowed_protections: vec![prot],
                    max_bytes: None,
                    domain_constraints: Vec::new(),
                    is_meta: false,
                },
                64,
            )
            .expect("create pool");
    }

    fn kill_node(&mut self, nid: u64) {
        let pos = self
            .snodes
            .0
            .iter()
            .position(|(id, _)| *id == nid)
            .expect("node running");
        let (_, mut child) = self.snodes.0.swap_remove(pos);
        let _ = child.kill();
        let _ = child.wait();
    }

    fn stop(mut self) {
        drop(self.snodes);
        self.cnode.stop();
        self.cnode.join();
    }
}

fn pattern_bytes(len: usize, mul: u32, add: u32) -> Vec<u8> {
    (0..len as u32)
        .map(|i| (i.wrapping_mul(mul).wrapping_add(add) & 0xFF) as u8)
        .collect()
}

fn run_fiber<R: 'static>(reactor: &mut SnodeFiberReactor<R>, timeout: Duration) -> R {
    let deadline = Instant::now() + timeout;
    let mut done = Vec::new();
    while done.is_empty() {
        reactor.drive_once(now_ms());
        reactor.drain_finished(&mut done);
        if done.is_empty() {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for fiber completion, pending={}",
                reactor.pending_count()
            );
            thread::yield_now();
        }
    }
    done.pop().unwrap()
}

fn assert_delete_not_found(err: SnodeClientError, label: &str) {
    match err {
        SnodeClientError::QuorumNotReached {
            acked: 0,
            last_status_code: Some(CODE_NOT_FOUND),
            ..
        } => {}
        other => panic!("{label}: expected CODE_NOT_FOUND quorum error, got {other:?}"),
    }
}

#[test]
fn fiber_client_extent_ec_4_2_and_ulrc_3_2_1_with_sigkill() {
    let mut cluster = ExtentCluster::start(6, 0xF1BE_EC42_0321_0001);
    let rs42 = ProtectionSpec::Ec {
        k: 4,
        m: 2,
        stripe_unit: 4096,
    };
    let ulrc321 = ProtectionSpec::UniformLrc {
        k: 3,
        l: 2,
        g: 1,
        stripe_unit: 4096,
    };
    cluster.create_pool(1, "rs42-fiber", rs42);
    cluster.create_pool(2, "ulrc321-fiber", ulrc321);

    let map = cluster.cnode_client.get_map(0).expect("get_map");
    let rs_chunk: u128 = 0xF100_0001;
    let ulrc_chunk: u128 = 0xF200_0001;
    let rs_payload = pattern_bytes(32_771, 13, 7);
    let ulrc_payload = pattern_bytes(24_579, 29, 5);
    let ulrc_targets = place_chunk(&map, 2, ulrc_chunk, &ulrc321).expect("place ulrc");

    // 1. Healthy PUT + GET + GET_RANGE for both EC(4,2) and ULRC(3,2,1).
    let mut reactor: SnodeFiberReactor<Result<(), SnodeClientError>> =
        SnodeFiberReactor::from_anchor(&cluster.anchor).expect("fiber reactor");
    reactor.client_mut().update_map(map.clone());
    let rs_p = rs_payload.clone();
    let ulrc_p = ulrc_payload.clone();
    reactor.spawn(
        move |api| {
            let (a, deg) = snode_put_protected(api, 1, rs_chunk, rs_p.clone(), rs42)?;
            assert_eq!(a, 6);
            assert!(!deg);
            assert_eq!(snode_get_protected(api, 1, rs_chunk, rs42)?, rs_p);
            assert_eq!(
                snode_get_range_protected(api, 1, rs_chunk, 1234, 8192, rs42)?,
                rs_p[1234..9426]
            );

            let (a, deg) = snode_put_protected(api, 2, ulrc_chunk, ulrc_p.clone(), ulrc321)?;
            assert_eq!(a, 6);
            assert!(!deg);
            assert_eq!(snode_get_protected(api, 2, ulrc_chunk, ulrc321)?, ulrc_p);
            assert_eq!(
                snode_get_range_protected(api, 2, ulrc_chunk, 500, 9000, ulrc321)?,
                ulrc_p[500..9500]
            );
            Ok(())
        },
        now_ms(),
    );
    run_fiber(&mut reactor, Duration::from_secs(10)).expect("healthy fiber ops");

    // 2. SIGKILL 2 nodes carrying ULRC(3,2,1) data shards 0 and 1.
    //    RS(4,2) is MDS so any 2 killed nodes force 2-shard EC reconstruction;
    //    for ULRC(3,2,1), losing {0, 1} forces global RS fallback (avoiding
    //    the degenerate Cauchy pair {2, 3} where 1/(3^2) ^ 1 == 0).
    let kill_a = ulrc_targets[0].node_id;
    let kill_b = ulrc_targets[1].node_id;
    cluster.kill_node(kill_a);
    cluster.kill_node(kill_b);

    let mut degraded: SnodeFiberReactor<Result<(), SnodeClientError>> =
        SnodeFiberReactor::new(
            morze_snode_client::AsyncSnodeClient::from_map(map.clone()).with_timeout_ms(1_000),
        );
    let rs_p = rs_payload.clone();
    let ulrc_p = ulrc_payload.clone();
    degraded.spawn(
        move |api| {
            assert_eq!(snode_get_protected(api, 1, rs_chunk, rs42)?, rs_p);
            assert_eq!(
                snode_get_range_protected(api, 1, rs_chunk, 4000, 10_000, rs42)?,
                rs_p[4000..14_000]
            );
            assert_eq!(snode_get_protected(api, 2, ulrc_chunk, ulrc321)?, ulrc_p);
            assert_eq!(
                snode_get_range_protected(api, 2, ulrc_chunk, 1000, 8000, ulrc321)?,
                ulrc_p[1000..9000]
            );
            Ok(())
        },
        now_ms(),
    );
    run_fiber(&mut degraded, Duration::from_secs(15)).expect("degraded fiber recovery");

    // 3. Delete with 2 nodes killed succeeds with 4 acks (>= k=4 for EC, >= k=3 for ULRC),
    //    and a second delete preserves CODE_NOT_FOUND.
    let mut del_reactor: SnodeFiberReactor<(usize, SnodeClientError, usize, SnodeClientError)> =
        SnodeFiberReactor::new(
            morze_snode_client::AsyncSnodeClient::from_map(map).with_timeout_ms(1_000),
        );
    del_reactor.spawn(
        move |api| {
            let a1 = snode_delete_protected(api, 1, rs_chunk, rs42).expect("delete rs");
            let e1 = snode_delete_protected(api, 1, rs_chunk, rs42).expect_err("2nd delete rs");
            let a2 = snode_delete_protected(api, 2, ulrc_chunk, ulrc321).expect("delete ulrc");
            let e2 =
                snode_delete_protected(api, 2, ulrc_chunk, ulrc321).expect_err("2nd delete ulrc");
            (a1, e1, a2, e2)
        },
        now_ms(),
    );
    let (a1, e1, a2, e2) = run_fiber(&mut del_reactor, Duration::from_secs(10));
    assert!(a1 >= 4, "rs delete acked={a1}");
    assert_delete_not_found(e1, "fiber delete rs");
    assert!(a2 >= 3, "ulrc delete acked={a2}");
    assert_delete_not_found(e2, "fiber delete ulrc");

    cluster.stop();
}

#[cfg(feature = "tokio")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_client_extent_ec_4_2_and_ulrc_3_2_1_with_sigkill() {
    let mut cluster = ExtentCluster::start(6, 0x70C1_EC42_0321_0002);
    let rs42 = ProtectionSpec::Ec {
        k: 4,
        m: 2,
        stripe_unit: 4096,
    };
    let ulrc321 = ProtectionSpec::UniformLrc {
        k: 3,
        l: 2,
        g: 1,
        stripe_unit: 4096,
    };
    cluster.create_pool(1, "rs42-tokio", rs42);
    cluster.create_pool(2, "ulrc321-tokio", ulrc321);

    let map = cluster.cnode_client.get_map(0).expect("get_map");
    let client = TokioSnodeClient::from_anchor(&cluster.anchor)
        .await
        .expect("tokio snode client");

    let rs_chunk: u128 = 0x7100_0001;
    let ulrc_chunk: u128 = 0x7200_0001;
    let rs_payload = pattern_bytes(36_001, 19, 11);
    let ulrc_payload = pattern_bytes(28_003, 31, 3);
    let ulrc_targets = place_chunk(&map, 2, ulrc_chunk, &ulrc321).expect("place ulrc");

    // 1. Healthy PUT / GET / GET_RANGE.
    let (a, deg) = client
        .put_protected(1, rs_chunk, rs_payload.clone(), rs42)
        .await
        .expect("tokio put rs");
    assert_eq!(a, 6);
    assert!(!deg);
    assert_eq!(
        client
            .get_protected(1, rs_chunk, rs42)
            .await
            .expect("tokio get rs"),
        rs_payload
    );
    assert_eq!(
        client
            .get_range_protected(1, rs_chunk, 2000, 9000, rs42)
            .await
            .expect("tokio get_range rs"),
        &rs_payload[2000..11_000]
    );

    let (a, deg) = client
        .put_protected(2, ulrc_chunk, ulrc_payload.clone(), ulrc321)
        .await
        .expect("tokio put ulrc");
    assert_eq!(a, 6);
    assert!(!deg);
    assert_eq!(
        client
            .get_protected(2, ulrc_chunk, ulrc321)
            .await
            .expect("tokio get ulrc"),
        ulrc_payload
    );
    assert_eq!(
        client
            .get_range_protected(2, ulrc_chunk, 777, 10_000, ulrc321)
            .await
            .expect("tokio get_range ulrc"),
        &ulrc_payload[777..10_777]
    );

    // 2. SIGKILL ULRC data shard 0 first (tests ULRC local-XOR single-shard recovery),
    //    then ULRC data shard 1 (tests EC 2-shard MDS loss AND ULRC 2-shard global RS
    //    fallback, avoiding the degenerate Cauchy pair {2, 3} where 1/(3^2) ^ 1 == 0).
    cluster.kill_node(ulrc_targets[0].node_id);
    assert_eq!(
        client
            .get_protected(2, ulrc_chunk, ulrc321)
            .await
            .expect("tokio ulrc 1 down"),
        ulrc_payload
    );
    assert_eq!(
        client
            .get_range_protected(2, ulrc_chunk, 777, 10_000, ulrc321)
            .await
            .expect("tokio ulrc range 1 down"),
        &ulrc_payload[777..10_777]
    );

    cluster.kill_node(ulrc_targets[1].node_id);
    assert_eq!(
        client
            .get_protected(1, rs_chunk, rs42)
            .await
            .expect("tokio rs 2 down"),
        rs_payload
    );
    assert_eq!(
        client
            .get_range_protected(1, rs_chunk, 2000, 9000, rs42)
            .await
            .expect("tokio rs range 2 down"),
        &rs_payload[2000..11_000]
    );
    assert_eq!(
        client
            .get_protected(2, ulrc_chunk, ulrc321)
            .await
            .expect("tokio ulrc 2 down"),
        ulrc_payload
    );

    // 3. Delete both and confirm CODE_NOT_FOUND preservation on second delete.
    assert!(
        client
            .delete_protected(1, rs_chunk, rs42)
            .await
            .expect("tokio delete rs")
            >= 4
    );
    assert_delete_not_found(
        client
            .delete_protected(1, rs_chunk, rs42)
            .await
            .expect_err("2nd tokio delete rs"),
        "tokio delete rs",
    );
    assert!(
        client
            .delete_protected(2, ulrc_chunk, ulrc321)
            .await
            .expect("tokio delete ulrc")
            >= 3
    );
    assert_delete_not_found(
        client
            .delete_protected(2, ulrc_chunk, ulrc321)
            .await
            .expect_err("2nd tokio delete ulrc"),
        "tokio delete ulrc",
    );

    drop(client);
    cluster.stop();
}
