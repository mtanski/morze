//! Integration tests for `SnodeFiberReactor` sharing a caller-owned
//! `laneio::Ring` alongside `DOMAIN_TCP` and `DOMAIN_DEVICE` completions.

use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode::wire::{Anchor, AnchorPeer};
use cnode_server::node::{CnodeHandle, CnodeServer};
use diskio::FlushPolicy;
use morze_cnode_client::CnodeClient;
use morze_snode_client::{
    snode_append, snode_delete, snode_get, snode_get_range, snode_put, snode_seal,
    SnodeClientError, SnodeFiberReactor, CODE_SEALED,
};
use shinkansen::rpc::dispatch::CODE_NOT_FOUND;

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

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn spawn_cluster(
    tag: &str,
) -> (
    PathBuf,
    CnodeHandle,
    Anchor,
    CnodeClient,
    ChildGuard,
    ProtectionSpec,
) {
    let snode_bin = bin_path("snode");
    assert!(
        snode_bin.exists(),
        "build snode release binary first: {}",
        snode_bin.display()
    );

    let tmp_dir = std::env::temp_dir().join(format!("morze_fiber_{tag}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0xF1BE_0001_CAFE_BABE,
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
    let cnode = CnodeServer::spawn(cnode_server::node::CnodeConfig::new(
        1,
        anchor.clone(),
        db_path,
        bind_addr,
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
        std::thread::sleep(Duration::from_millis(25));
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
        std::thread::sleep(Duration::from_millis(50));
    }

    let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let policy = PoolPolicy {
        device_class: None,
        failure_domain_level: "rack".to_string(),
        flush_policy: FlushPolicy::Fsync,
        default_protection: rep32,
        allowed_protections: vec![rep32],
        max_bytes: None,
        domain_constraints: Vec::new(),
        is_meta: false,
    };
    cnode_client
        .create_pool(1, "default".to_string(), policy, 64)
        .expect("create pool 1");

    (tmp_dir, cnode, anchor, cnode_client, snodes, rep32)
}

fn drive_until_done<R: 'static>(
    reactor: &mut SnodeFiberReactor<R>,
    expected: usize,
    timeout: Duration,
) -> Vec<R> {
    let deadline = Instant::now() + timeout;
    let mut results = Vec::with_capacity(expected);
    while results.len() < expected {
        reactor.drive_once(now_ms());
        reactor.drain_finished(&mut results);
        if results.len() < expected {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for fibers: got {}/{expected}, pending={}",
                results.len(),
                reactor.pending_count()
            );
            std::thread::yield_now();
        }
    }
    assert_eq!(reactor.pending_count(), 0);
    results
}

#[test]
fn fiber_reactor_shares_ring_and_runs_concurrent_ops() {
    let (tmp_dir, _cnode, _anchor, mut cnode_client, _snodes, rep32) = spawn_cluster("shared");
    let map = cnode_client.get_map(0).expect("get_map");

    let ring = Arc::new(laneio::Ring::new(512, 2048).expect("create shared laneio::Ring"));
    let tcp_ud = laneio::tag(laneio::DOMAIN_TCP) | 0x1234;
    let dev_ud = laneio::tag(laneio::DOMAIN_DEVICE) | 0x5678;

    let mut reactor: SnodeFiberReactor<Result<(), String>> =
        SnodeFiberReactor::on_ring(map, Arc::clone(&ring));

    // Park dummy TCP and DEVICE completions on the shared ring before fibers run.
    ring.park(tcp_ud, 0);
    ring.park(dev_ud, 0);

    let t0 = now_ms();

    // Fiber 1: PUT -> GET -> DELETE
    reactor.spawn(
        move |api| {
            let payload = b"hello-from-fiber-put-and-range!".to_vec();
            let (acked, degraded) =
                snode_put(api, 1, 1001, payload.clone(), rep32).map_err(|e| e.to_string())?;
            if acked < 2 || degraded {
                return Err(format!("unexpected put result: acked={acked} degraded={degraded}"));
            }
            let got = snode_get(api, 1, 1001, rep32).map_err(|e| e.to_string())?;
            if got != payload {
                return Err(format!("get mismatch: got {} bytes", got.len()));
            }
            let del_acked = snode_delete(api, 1, 1001, rep32).map_err(|e| e.to_string())?;
            if del_acked < 2 {
                return Err(format!("unexpected delete acked={del_acked}"));
            }
            Ok(())
        },
        t0,
    );

    // Fiber 2: APPEND -> APPEND -> GET_RANGE -> SEAL -> post-seal APPEND (CODE_SEALED)
    reactor.spawn(
        move |api| {
            let (len1, _) =
                snode_append(api, 1, 1002, 0, b"first-".to_vec(), rep32).map_err(|e| e.to_string())?;
            if len1 != 6 {
                return Err(format!("expected len1=6, got {len1}"));
            }
            let (len2, _) = snode_append(api, 1, 1002, len1, b"second!".to_vec(), rep32)
                .map_err(|e| e.to_string())?;
            if len2 != 13 {
                return Err(format!("expected len2=13, got {len2}"));
            }
            let range = snode_get_range(api, 1, 1002, 0, 13, rep32).map_err(|e| e.to_string())?;
            if range != b"first-second!" {
                return Err(format!("append range mismatch: {range:?}"));
            }
            let final_len = snode_seal(api, 1, 1002, rep32).map_err(|e| e.to_string())?;
            if final_len != 13 {
                return Err(format!("expected final_len=13, got {final_len}"));
            }
            match snode_append(api, 1, 1002, final_len, b"late".to_vec(), rep32) {
                Err(SnodeClientError::Rpc { code, .. }) if code == CODE_SEALED => Ok(()),
                other => Err(format!("expected CODE_SEALED after seal, got {other:?}")),
            }
        },
        t0,
    );

    // Fiber 3: missing chunk GET_RANGE -> CODE_NOT_FOUND
    reactor.spawn(
        move |api| match snode_get_range(api, 1, 9999, 0, 64, rep32) {
            Err(SnodeClientError::Rpc { code, .. }) if code == CODE_NOT_FOUND => Ok(()),
            other => Err(format!("expected CODE_NOT_FOUND, got {other:?}")),
        },
        t0,
    );

    // Fiber 4: invalid pool ID -> immediate submit error resumed into fiber
    reactor.spawn(
        move |api| match snode_get_range(api, 999, 1, 0, 16, rep32) {
            Err(_) => Ok(()),
            Ok(data) => Err(format!("expected error for missing pool, got {} bytes", data.len())),
        },
        t0,
    );

    let results = drive_until_done(&mut reactor, 4, Duration::from_secs(10));
    for (idx, res) in results.into_iter().enumerate() {
        assert!(res.is_ok(), "fiber {idx} failed: {res:?}");
    }

    // Verify foreign completions parked on the shared ring were NOT consumed by AsyncSnodeClient.
    let mut tcp_out = Vec::new();
    let mut dev_out = Vec::new();
    ring.take(laneio::DOMAIN_TCP, &mut tcp_out);
    ring.take(laneio::DOMAIN_DEVICE, &mut dev_out);
    assert_eq!(tcp_out, vec![(tcp_ud, 0)], "DOMAIN_TCP completion disturbed");
    assert_eq!(dev_out, vec![(dev_ud, 0)], "DOMAIN_DEVICE completion disturbed");

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn fiber_reactor_timeout_on_unreachable_node() {
    let (tmp_dir, _cnode, _anchor, mut cnode_client, mut snodes, rep32) = spawn_cluster("timeout");
    let map = cnode_client.get_map(0).expect("get_map");

    // Kill all 3 snodes so the op times out cleanly.
    drop(std::mem::replace(&mut snodes, ChildGuard(Vec::new())));

    let ring = Arc::new(laneio::Ring::new(512, 2048).expect("create ring"));
    let client = morze_snode_client::AsyncSnodeClient::from_map_on_ring(map, ring)
        .with_timeout_ms(200);
    let mut reactor: SnodeFiberReactor<Result<Vec<u8>, SnodeClientError>> =
        SnodeFiberReactor::new(client);

    reactor.spawn(
        move |api| snode_get_range(api, 1, 4242, 0, 16, rep32),
        now_ms(),
    );

    let results = drive_until_done(&mut reactor, 1, Duration::from_secs(5));
    assert!(
        matches!(results.into_iter().next(), Some(Err(_))),
        "expected timeout error when all snodes are down"
    );

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn shared_ring_two_bearers_distinct_bgid_and_no_crosstalk() {
    use shinkansen::bearer::iouring_batch::BatchIoUring;

    let ring = Arc::new(laneio::Ring::new(512, 2048).expect("create shared ring"));
    let bind: SocketAddr = "127.0.0.1:0".parse().unwrap();

    let mut b1 = BatchIoUring::bind_on_ring_with_sizing(bind, 2048, 16, 16, Arc::clone(&ring))
        .expect("bind b1");
    let mut b2 = BatchIoUring::bind_on_ring_with_sizing(bind, 2048, 16, 16, Arc::clone(&ring))
        .expect("bind b2");

    assert_ne!(b1.bgid(), b2.bgid(), "shared-ring bearers must get distinct bgids");

    b1.arm_receive_on_owner().expect("arm b1");
    b2.arm_receive_on_owner().expect("arm b2");

    let sender = UdpSocket::bind("127.0.0.1:0").expect("bind sender");
    sender.send_to(b"for-b1", b1.local_addr()).expect("send to b1");
    sender.send_to(b"for-b2", b2.local_addr()).expect("send to b2");

    let deadline = Instant::now() + Duration::from_secs(2);
    let mut buf = [0u8; 2048];
    let mut got_b1 = false;
    while !got_b1 {
        if let Some((n, _peer)) = b1.poll_recv(&mut buf).expect("poll b1") {
            assert_eq!(
                &buf[..n],
                b"for-b1",
                "b1 must not receive b2's datagram"
            );
            got_b1 = true;
        } else {
            assert!(Instant::now() < deadline, "timed out waiting for b1 datagram");
            std::thread::yield_now();
        }
    }

    drop(b1);
    drop(b2);
}

#[test]
fn drop_bearer_mid_op_preserves_foreign_completions() {
    use shinkansen::bearer::iouring_batch::BatchIoUring;

    let ring = Arc::new(laneio::Ring::new(512, 2048).expect("create shared ring"));
    let tcp_ud = laneio::tag(laneio::DOMAIN_TCP) | 0xA1B2;
    let dev_ud = laneio::tag(laneio::DOMAIN_DEVICE) | 0xC3D4;
    ring.park(tcp_ud, 42);
    ring.park(dev_ud, 99);

    let bind: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut b = BatchIoUring::bind_on_ring_with_sizing(bind, 2048, 16, 16, Arc::clone(&ring))
        .expect("bind bearer");
    b.arm_receive_on_owner().expect("arm bearer");

    // Send a datagram right before dropping mid-op without reaping.
    let sender = UdpSocket::bind("127.0.0.1:0").expect("bind sender");
    sender.send_to(b"mid-op-pkt", b.local_addr()).expect("send");
    let _ = b.send(b"mid-op-tx", &sender.local_addr().unwrap());
    let _ = b.submit_tx();

    // Drop immediately while RX multishot and possibly TX are live.
    drop(b);

    let mut tcp_out = Vec::new();
    let mut dev_out = Vec::new();
    ring.take(laneio::DOMAIN_TCP, &mut tcp_out);
    ring.take(laneio::DOMAIN_DEVICE, &mut dev_out);
    assert_eq!(tcp_out, vec![(tcp_ud, 42)], "DOMAIN_TCP completion lost on drop");
    assert_eq!(dev_out, vec![(dev_ud, 99)], "DOMAIN_DEVICE completion lost on drop");
}

#[test]
fn bind_on_ring_rejects_undersized_ring() {
    use shinkansen::bearer::iouring_batch::BatchIoUring;

    let tiny = Arc::new(laneio::Ring::new(8, 32).expect("create tiny ring"));
    let bind: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let err = match BatchIoUring::bind_on_ring(bind, 2048, tiny) {
        Ok(_) => panic!("expected InvalidInput for undersized ring"),
        Err(e) => e,
    };
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
}
