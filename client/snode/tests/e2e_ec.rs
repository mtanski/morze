//! End-to-end EC and Uniform LRC tests against real `CnodeServer` and real
//! `ExtentFs` (`snode --device`) storage processes.
//!
//! Covers:
//! - RS `(4, 2)` and non-multiple ULRC `(3, 2, 1)` on 6 real `ExtentFs` `snode`s.
//! - ULRC `(4, 2, 1)` on 7 real `ExtentFs` `snode`s (width = 4 + 2 + 1 = 7).
//! - Put, get, range get, `get_versioned_from_device`, degraded reconstruction
//!   after killing drives, client-side `repair_ec` / `repair_ulrc`, `put_auto` /
//!   `get_auto` / `delete_auto`, stale-epoch `ClusterMap` refresh + retry on
//!   put/get/range/repair/delete, and `CODE_NOT_FOUND` preservation on delete.

use std::net::{SocketAddr, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use cnode::map::{
    DeviceRecord, DeviceState, DriveCaps, FailureDomain, PoolPolicy, ProtectionSpec,
};
use cnode::placement::place_chunk;
use cnode::wire::{Anchor, AnchorPeer};
use cnode_server::node::{CnodeConfig, CnodeHandle, CnodeServer};
use diskio::{format_extent_store, DeviceClass, ExtentFormatConfig, FlushPolicy};
use morze_cnode_client::CnodeClient;
use morze_snode_client::{
    SnodeClient, SnodeClientError, CODE_NOT_FOUND, CODE_STALE_EPOCH, OP_POOL_DELETE, OP_POOL_GET,
    OP_POOL_GET_RANGE, OP_POOL_PUT,
};
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
use shinkansen::transport::Budget;
use tempfile::TempDir;

struct ChildGuard(Vec<(u64, u16, PathBuf, Child)>);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        for (_, _, _, mut child) in self.0.drain(..) {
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

fn spawn_extent_snode(
    snode_bin: &Path,
    img_path: &Path,
    anchor_path: &Path,
    node_id: u64,
    port: u16,
) -> Child {
    Command::new(snode_bin)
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
        .expect("spawn snode --device")
}

struct TestCluster {
    _tmp: TempDir,
    snode_bin: PathBuf,
    anchor: Anchor,
    anchor_path: PathBuf,
    cnode: CnodeHandle,
    cnode_client: CnodeClient,
    snodes: ChildGuard,
}

impl TestCluster {
    fn start(node_count: u64, cluster_uuid: u128) -> Self {
        let snode_bin = bin_path("snode");
        assert!(
            snode_bin.exists(),
            "build snode binary first: {}",
            snode_bin.display()
        );
        let tmp = TempDir::new().expect("create tempdir");
        let cnode_port = free_udp_port();
        let anchor = Anchor {
            cluster_uuid,
            peers: vec![AnchorPeer {
                id: 1,
                addr: format!("127.0.0.1:{cnode_port}"),
                raft_secret: None,
            }],
            auth_token: None,
            raft_token: None,
        };
        let anchor_path = tmp.path().join("anchor.json");
        anchor.save(&anchor_path).expect("save anchor.json");

        let bind_addr: SocketAddr = anchor.peers[0].addr.parse().unwrap();
        let db_path = tmp.path().join("cnode-1.redb");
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
            thread::sleep(Duration::from_millis(50));
        }

        let mut snodes = ChildGuard(Vec::new());
        for node_id in 1..=node_count {
            let img_path = tmp.path().join(format!("snode-{node_id}.mzex"));
            format_image(&img_path);
            let port = free_udp_port();
            let child = spawn_extent_snode(&snode_bin, &img_path, &anchor_path, node_id, port);
            snodes.0.push((node_id, port, img_path, child));
        }

        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Ok(map) = cnode_client.get_map(0) {
                if map.nodes.len() == node_count as usize {
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "not all {node_count} extent snodes registered"
            );
            thread::sleep(Duration::from_millis(100));
        }

        Self {
            _tmp: tmp,
            snode_bin,
            anchor,
            anchor_path,
            cnode,
            cnode_client,
            snodes,
        }
    }

    fn create_pool(&mut self, pool_id: u32, name: &str, prot: ProtectionSpec) {
        let policy = PoolPolicy {
            device_class: Some(DeviceClass::Nvme),
            failure_domain_level: "rack".to_string(),
            flush_policy: FlushPolicy::Fsync,
            default_protection: prot,
            allowed_protections: vec![prot],
            max_bytes: None,
            domain_constraints: Vec::new(),
            is_meta: false,
        };
        self.cnode_client
            .create_pool(pool_id, name.to_string(), policy, 64)
            .expect("create pool");
    }

    fn kill_node(&mut self, nid: u64) -> (u64, u16, PathBuf) {
        let pos = self
            .snodes
            .0
            .iter()
            .position(|(id, _, _, _)| *id == nid)
            .expect("node running");
        let (id, port, img_path, mut child) = self.snodes.0.swap_remove(pos);
        let _ = child.kill();
        let _ = child.wait();
        (id, port, img_path)
    }

    fn restart_wiped_node(&mut self, id: u64, port: u16, img_path: PathBuf) {
        let _ = std::fs::remove_file(&img_path);
        format_image(&img_path);
        let child = spawn_extent_snode(&self.snode_bin, &img_path, &self.anchor_path, id, port);
        self.snodes.0.push((id, port, img_path, child));
    }

    fn wait_for_node_ready(
        &self,
        client: &mut SnodeClient,
        addr: SocketAddr,
        pool_id: u32,
        _chunk_id: u128,
    ) {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            match client.delete_from_device(addr, pool_id, u128::MAX) {
                Ok(())
                | Err(SnodeClientError::Rpc {
                    code: CODE_NOT_FOUND,
                    ..
                }) => {
                    let _ = client.refresh_map();
                    return;
                }
                Err(_) => {
                    assert!(Instant::now() < deadline, "restarted snode {addr} not ready");
                    thread::sleep(Duration::from_millis(50));
                }
            }
        }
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
fn e2e_6x_extent_rs_4_2_and_ulrc_3_2_1() {
    let mut cluster = TestCluster::start(6, 0xEC04_0203_0201_0001);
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
    cluster.create_pool(1, "rs42-extent", rs42);
    cluster.create_pool(2, "ulrc321-extent", ulrc321);

    let mut client = SnodeClient::from_anchor(&cluster.anchor)
        .expect("snode client")
        .with_timeout_ms(2_000);
    client.refresh_map().expect("refresh map");

    // --- RS (4, 2) on 6 real ExtentFs snodes ---
    let rs_chunk: u128 = 0x1001_0000_0001;
    let rs_payload = pattern_bytes(65_539, 17, 5);
    assert_eq!(
        client.put_ec(1, rs_chunk, &rs_payload, 4, 2, 4096).expect("put_ec"),
        6
    );
    assert_eq!(
        client.get_ec(1, rs_chunk, 4, 2, 4096).expect("get_ec healthy"),
        rs_payload
    );
    assert_eq!(
        client
            .get_range_ec(1, rs_chunk, 1234, 8192, 4, 2, 4096)
            .expect("get_range_ec healthy"),
        &rs_payload[1234..1234 + 8192]
    );

    // Check *_auto dispatch and get_versioned_from_device on real ExtentFs.
    let rs_auto_chunk: u128 = 0x1001_0000_0002;
    assert_eq!(
        client.put_auto(1, rs_auto_chunk, &rs_payload).expect("put_auto"),
        6
    );
    assert_eq!(
        client.get_auto(1, rs_auto_chunk).expect("get_auto"),
        rs_payload
    );
    let rs_targets = place_chunk(client.map(), 1, rs_chunk, &rs42).expect("place rs");
    let shard0_addr: SocketAddr = format!("{}:{}", rs_targets[0].addr, rs_targets[0].udp_port)
        .parse()
        .unwrap();
    let (ver, shard0_raw) = client
        .get_versioned_from_device(shard0_addr, 1, rs_chunk)
        .expect("get_versioned_from_device");
    assert_eq!(ver, (0, 0), "OP_POOL_PUT stores unversioned (0,0)");
    assert_eq!(
        shard0_raw,
        client
            .get_from_device(shard0_addr, 1, rs_chunk)
            .expect("get_from_device")
    );
    assert!(client.delete_auto(1, rs_auto_chunk).expect("delete_auto") >= 4);

    // Kill 2 RS data shards -> verify degraded reconstruction.
    let down_a = cluster.kill_node(rs_targets[0].node_id);
    let down_b = cluster.kill_node(rs_targets[1].node_id);
    assert_eq!(
        client.get_ec(1, rs_chunk, 4, 2, 4096).expect("get_ec 2 down"),
        rs_payload
    );
    assert_eq!(
        client
            .get_range_ec(1, rs_chunk, 4000, 12000, 4, 2, 4096)
            .expect("get_range_ec 2 down"),
        &rs_payload[4000..16000]
    );

    // Restart 2 wiped ExtentFs snodes and run repair_ec.
    cluster.restart_wiped_node(down_a.0, down_a.1, down_a.2);
    cluster.restart_wiped_node(down_b.0, down_b.1, down_b.2);
    let addr_a: SocketAddr = format!("127.0.0.1:{}", down_a.1).parse().unwrap();
    let addr_b: SocketAddr = format!("127.0.0.1:{}", down_b.1).parse().unwrap();
    cluster.wait_for_node_ready(&mut client, addr_a, 1, rs_chunk);
    cluster.wait_for_node_ready(&mut client, addr_b, 1, rs_chunk);
    assert_eq!(
        client.repair_ec(1, rs_chunk, 4, 2, 4096).expect("repair_ec"),
        2
    );

    // Kill 2 DIFFERENT shards -> verify repair restored full redundancy.
    let down_c = cluster.kill_node(rs_targets[2].node_id);
    let down_d = cluster.kill_node(rs_targets[4].node_id);
    assert_eq!(
        client
            .get_ec(1, rs_chunk, 4, 2, 4096)
            .expect("get_ec 2 different down after repair"),
        rs_payload
    );
    cluster.restart_wiped_node(down_c.0, down_c.1, down_c.2);
    cluster.restart_wiped_node(down_d.0, down_d.1, down_d.2);
    let addr_c: SocketAddr = format!("127.0.0.1:{}", down_c.1).parse().unwrap();
    let addr_d: SocketAddr = format!("127.0.0.1:{}", down_d.1).parse().unwrap();
    cluster.wait_for_node_ready(&mut client, addr_c, 1, rs_chunk);
    cluster.wait_for_node_ready(&mut client, addr_d, 1, rs_chunk);
    assert_eq!(
        client.repair_ec(1, rs_chunk, 4, 2, 4096).expect("repair_ec 2"),
        2
    );

    // Delete RS chunk and confirm second delete preserves CODE_NOT_FOUND.
    assert!(client.delete_ec(1, rs_chunk, 4, 2, 4096).expect("delete_ec") >= 4);
    assert_delete_not_found(
        client
            .delete_ec(1, rs_chunk, 4, 2, 4096)
            .expect_err("second delete_ec must report CODE_NOT_FOUND"),
        "delete_ec",
    );

    // --- Non-multiple ULRC (3, 2, 1) on 6 real ExtentFs snodes (k % l != 0) ---
    let ulrc_chunk: u128 = 0x2002_0000_0001;
    let ulrc_payload = pattern_bytes(50_003, 31, 9);
    assert_eq!(
        client
            .put_ulrc(2, ulrc_chunk, &ulrc_payload, 3, 2, 1, 4096)
            .expect("put_ulrc 3:2:1"),
        6
    );
    assert_eq!(
        client
            .get_ulrc(2, ulrc_chunk, 3, 2, 1, 4096)
            .expect("get_ulrc 3:2:1 healthy"),
        ulrc_payload
    );
    assert_eq!(
        client
            .get_range_ulrc(2, ulrc_chunk, 500, 18_000, 3, 2, 1, 4096)
            .expect("get_range_ulrc 3:2:1 healthy"),
        &ulrc_payload[500..18_500]
    );

    let ulrc_targets = place_chunk(client.map(), 2, ulrc_chunk, &ulrc321).expect("place ulrc321");
    let u_down_a = cluster.kill_node(ulrc_targets[0].node_id);
    assert_eq!(
        client
            .get_ulrc(2, ulrc_chunk, 3, 2, 1, 4096)
            .expect("get_ulrc 3:2:1 local-XOR"),
        ulrc_payload
    );
    assert_eq!(
        client
            .get_range_ulrc(2, ulrc_chunk, 500, 18_000, 3, 2, 1, 4096)
            .expect("get_range_ulrc 3:2:1 local-XOR"),
        &ulrc_payload[500..18_500]
    );
    cluster.restart_wiped_node(u_down_a.0, u_down_a.1, u_down_a.2);
    let u_addr_a: SocketAddr = format!("127.0.0.1:{}", u_down_a.1).parse().unwrap();
    cluster.wait_for_node_ready(&mut client, u_addr_a, 2, ulrc_chunk);
    assert_eq!(
        client
            .repair_ulrc(2, ulrc_chunk, 3, 2, 1, 4096)
            .expect("repair_ulrc 3:2:1"),
        1
    );

    // Delete ULRC(3,2,1) chunk and confirm second delete preserves CODE_NOT_FOUND.
    assert!(
        client
            .delete_ulrc(2, ulrc_chunk, 3, 2, 1, 4096)
            .expect("delete_ulrc 3:2:1")
            >= 3
    );
    assert_delete_not_found(
        client
            .delete_ulrc(2, ulrc_chunk, 3, 2, 1, 4096)
            .expect_err("second delete_ulrc 3:2:1 must report CODE_NOT_FOUND"),
        "delete_ulrc 3:2:1",
    );

    cluster.stop();
}

#[test]
fn e2e_7x_extent_ulrc_4_2_1() {
    // ULRC(4, 2, 1) has stripe width k + l + g = 7, so it requires 7 drives.
    let mut cluster = TestCluster::start(7, 0xEC04_0201_0000_0002);
    let ulrc421 = ProtectionSpec::UniformLrc {
        k: 4,
        l: 2,
        g: 1,
        stripe_unit: 4096,
    };
    cluster.create_pool(1, "ulrc421-extent", ulrc421);

    let mut client = SnodeClient::from_anchor(&cluster.anchor)
        .expect("snode client")
        .with_timeout_ms(2_000);
    client.refresh_map().expect("refresh map");

    let chunk_id: u128 = 0x4210_0000_0001;
    let payload = pattern_bytes(60_011, 23, 7);
    assert_eq!(
        client
            .put_protected(1, chunk_id, &payload, &ulrc421)
            .expect("put_protected ulrc421"),
        7
    );
    assert_eq!(
        client
            .get_protected(1, chunk_id, &ulrc421)
            .expect("get_protected ulrc421 healthy"),
        payload
    );
    assert_eq!(
        client
            .get_range_protected(1, chunk_id, 250, 12_500, &ulrc421)
            .expect("get_range_protected ulrc421 healthy"),
        &payload[250..12_750]
    );

    let targets = place_chunk(client.map(), 1, chunk_id, &ulrc421).expect("place ulrc421");
    let down_a = cluster.kill_node(targets[0].node_id);
    assert_eq!(
        client
            .get_ulrc(1, chunk_id, 4, 2, 1, 4096)
            .expect("get_ulrc 4:2:1 local-XOR"),
        payload
    );
    assert_eq!(
        client
            .get_range_ulrc(1, chunk_id, 250, 12_500, 4, 2, 1, 4096)
            .expect("get_range_ulrc 4:2:1 local-XOR"),
        &payload[250..12_750]
    );

    cluster.restart_wiped_node(down_a.0, down_a.1, down_a.2);
    let addr_a: SocketAddr = format!("127.0.0.1:{}", down_a.1).parse().unwrap();
    cluster.wait_for_node_ready(&mut client, addr_a, 1, chunk_id);
    assert_eq!(
        client
            .repair_ulrc(1, chunk_id, 4, 2, 1, 4096)
            .expect("repair_ulrc 4:2:1"),
        1
    );

    // Kill 2 shards (1 data + 1 global parity) -> full reconstruction.
    let down_b = cluster.kill_node(targets[1].node_id);
    let down_c = cluster.kill_node(targets[4].node_id);
    assert_eq!(
        client
            .get_ulrc(1, chunk_id, 4, 2, 1, 4096)
            .expect("get_ulrc 4:2:1 2 down"),
        payload
    );
    cluster.restart_wiped_node(down_b.0, down_b.1, down_b.2);
    cluster.restart_wiped_node(down_c.0, down_c.1, down_c.2);
    let addr_b: SocketAddr = format!("127.0.0.1:{}", down_b.1).parse().unwrap();
    let addr_c: SocketAddr = format!("127.0.0.1:{}", down_c.1).parse().unwrap();
    cluster.wait_for_node_ready(&mut client, addr_b, 1, chunk_id);
    cluster.wait_for_node_ready(&mut client, addr_c, 1, chunk_id);
    assert_eq!(
        client
            .repair_ulrc(1, chunk_id, 4, 2, 1, 4096)
            .expect("repair_ulrc 4:2:1 2 shards"),
        2
    );

    assert!(
        client
            .delete_ulrc(1, chunk_id, 4, 2, 1, 4096)
            .expect("delete_ulrc 4:2:1")
            >= 4
    );
    assert_delete_not_found(
        client
            .delete_ulrc(1, chunk_id, 4, 2, 1, 4096)
            .expect_err("second delete_ulrc 4:2:1 must report CODE_NOT_FOUND"),
        "delete_ulrc 4:2:1",
    );

    cluster.stop();
}

#[test]
fn mock_stale_epoch_refresh_on_put_get_repair_and_delete() {
    use std::collections::HashMap;
    use std::sync::Mutex;

    struct EpochFencedStore {
        min_epoch: u64,
        data: Arc<Mutex<HashMap<(u32, u128), Vec<u8>>>>,
    }

    struct PutHandler(Arc<EpochFencedStore>);
    impl RpcHandler for PutHandler {
        fn name(&self) -> &'static str {
            "put"
        }
        fn tag(&self) -> u8 {
            OP_POOL_PUT
        }
        fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
            if req.epoch < self.0.min_epoch {
                return Reply::err(CODE_STALE_EPOCH, "stale").into();
            }
            let pool = u32::from_le_bytes(req.payload[0..4].try_into().unwrap());
            let id = u128::from_le_bytes(req.payload[4..20].try_into().unwrap());
            self.0
                .data
                .lock()
                .unwrap()
                .insert((pool, id), req.payload[21..].to_vec());
            Reply::ok(Vec::new()).into()
        }
    }

    struct GetHandler(Arc<EpochFencedStore>);
    impl RpcHandler for GetHandler {
        fn name(&self) -> &'static str {
            "get"
        }
        fn tag(&self) -> u8 {
            OP_POOL_GET
        }
        fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
            if req.epoch < self.0.min_epoch {
                return Reply::err(CODE_STALE_EPOCH, "stale").into();
            }
            let pool = u32::from_le_bytes(req.payload[0..4].try_into().unwrap());
            let id = u128::from_le_bytes(req.payload[4..20].try_into().unwrap());
            match self.0.data.lock().unwrap().get(&(pool, id)) {
                Some(v) => Reply::ok(v.clone()).into(),
                None => Reply::err(CODE_NOT_FOUND, "not found").into(),
            }
        }
    }

    struct GetRangeHandler(Arc<EpochFencedStore>);
    impl RpcHandler for GetRangeHandler {
        fn name(&self) -> &'static str {
            "get_range"
        }
        fn tag(&self) -> u8 {
            OP_POOL_GET_RANGE
        }
        fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
            if req.epoch < self.0.min_epoch {
                return Reply::err(CODE_STALE_EPOCH, "stale").into();
            }
            let pool = u32::from_le_bytes(req.payload[0..4].try_into().unwrap());
            let id = u128::from_le_bytes(req.payload[4..20].try_into().unwrap());
            let off = u64::from_le_bytes(req.payload[20..28].try_into().unwrap()) as usize;
            let len = u32::from_le_bytes(req.payload[28..32].try_into().unwrap()) as usize;
            match self.0.data.lock().unwrap().get(&(pool, id)) {
                Some(v) => {
                    let s = off.min(v.len());
                    let e = s.saturating_add(len).min(v.len());
                    Reply::ok(v[s..e].to_vec()).into()
                }
                None => Reply::err(CODE_NOT_FOUND, "not found").into(),
            }
        }
    }

    struct DelHandler(Arc<EpochFencedStore>);
    impl RpcHandler for DelHandler {
        fn name(&self) -> &'static str {
            "del"
        }
        fn tag(&self) -> u8 {
            OP_POOL_DELETE
        }
        fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
            if req.epoch < self.0.min_epoch {
                return Reply::err(CODE_STALE_EPOCH, "stale").into();
            }
            let pool = u32::from_le_bytes(req.payload[0..4].try_into().unwrap());
            let id = u128::from_le_bytes(req.payload[4..20].try_into().unwrap());
            if self.0.data.lock().unwrap().remove(&(pool, id)).is_some() {
                Reply::ok(Vec::new()).into()
            } else {
                Reply::err(CODE_NOT_FOUND, "not found").into()
            }
        }
    }

    let tmp = TempDir::new().expect("tempdir");
    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0x57A1_E000_0000_0001,
        peers: vec![AnchorPeer {
            id: 1,
            addr: format!("127.0.0.1:{cnode_port}"),
            raft_secret: None,
        }],
        auth_token: None,
        raft_token: None,
    };
    let mut cnode = CnodeServer::spawn(CnodeConfig::new(
        1,
        anchor.clone(),
        tmp.path().join("cnode.redb"),
        anchor.peers[0].addr.parse().unwrap(),
    ))
    .expect("spawn cnode");
    let mut cnode_client = CnodeClient::from_anchor(&anchor).expect("cnode client");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if cnode_client.status().map(|s| s.leader_id != 0).unwrap_or(false) {
            break;
        }
        assert!(Instant::now() < deadline, "cnode leader");
        thread::sleep(Duration::from_millis(50));
    }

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
    for (pool_id, name, prot) in [(1, "rs42", rs42), (2, "ulrc321", ulrc321)] {
        cnode_client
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

    // Start 6 mock servers that fence against any epoch below min_epoch.
    let stop = Arc::new(AtomicBool::new(false));
    let mut joins = Vec::new();
    let mut stores = Vec::new();
    for node_id in 1..=6u64 {
        let port = free_udp_port();
        let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
        cnode_client
            .register_node(
                node_id,
                "127.0.0.1".to_string(),
                FailureDomain(vec![("rack".to_string(), format!("r{node_id}"))]),
                vec![DeviceRecord {
                    device_id: 1,
                    udp_port: port,
                    caps: DriveCaps {
                        device_class: DeviceClass::Nvme,
                        alloc_unit_bytes: 64 * 1024,
                        lanes: 1,
                    },
                    shard_count: 4,
                    capacity_bytes: 64 * 1024 * 64,
                    used_bytes: 0,
                    state: DeviceState::In,
                    rdma: None,
                }],
                u64::MAX,
            )
            .expect("register mock node");
        let store_data = Arc::new(Mutex::new(HashMap::new()));
        stores.push((node_id, Arc::clone(&store_data)));
        let stop_t = Arc::clone(&stop);
        let (tx, rx) = std::sync::mpsc::channel();
        joins.push(thread::spawn(move || {
            let store = Arc::new(EpochFencedStore {
                min_epoch: 10,
                data: store_data,
            });
            let bearer = BatchIoUring::bind(addr, 65_507).expect("bind");
            let mut sess = Session::server(bearer, Budget::new(64, 4096));
            sess.add_handler(Box::new(PutHandler(Arc::clone(&store))));
            sess.add_handler(Box::new(GetHandler(Arc::clone(&store))));
            sess.add_handler(Box::new(GetRangeHandler(Arc::clone(&store))));
            sess.add_handler(Box::new(DelHandler(Arc::clone(&store))));
            let _ = tx.send(());
            while !stop_t.load(Ordering::Relaxed) {
                let _ = sess.poll(morze_client_core::now_ms());
                thread::yield_now();
            }
        }));
        rx.recv().expect("mock started");
    }

    // Advance cnode map epoch past 10 while client starts with stale map epoch 1.
    while cnode_client.get_map(0).expect("map").map_epoch < 10 {
        let cur = cnode_client.get_map(0).expect("map");
        let id = cur.pools.len() as u32 + 100;
        cnode_client
            .create_pool(
                id,
                format!("bump-{id}"),
                PoolPolicy {
                    device_class: Some(DeviceClass::Nvme),
                    failure_domain_level: "rack".to_string(),
                    flush_policy: FlushPolicy::Fsync,
                    default_protection: rs42,
                    allowed_protections: vec![rs42],
                    max_bytes: None,
                    domain_constraints: Vec::new(),
                    is_meta: false,
                },
                16,
            )
            .expect("bump epoch");
    }
    let fresh_map = cnode_client.get_map(0).expect("fresh map");
    let mut stale_map = fresh_map.clone();
    stale_map.map_epoch = 1;

    // 1. put_ec refreshes stale map and succeeds.
    let mut c = SnodeClient::from_map(&anchor, stale_map.clone())
        .expect("client")
        .with_timeout_ms(2_000);
    let data = pattern_bytes(16_384, 7, 3);
    assert_eq!(c.put_ec(1, 10, &data, 4, 2, 4096).expect("put_ec stale"), 6);
    assert!(c.map().map_epoch >= 10);

    // 2. get_ec refreshes stale map and succeeds.
    let mut c = SnodeClient::from_map(&anchor, stale_map.clone())
        .expect("client")
        .with_timeout_ms(2_000);
    assert_eq!(c.get_ec(1, 10, 4, 2, 4096).expect("get_ec stale"), data);
    assert!(c.map().map_epoch >= 10);

    // 3. repair_ec refreshes stale map and repairs a missing shard.
    let targets = place_chunk(&fresh_map, 1, 10, &rs42).expect("place rs");
    stores
        .iter()
        .find(|(nid, _)| *nid == targets[0].node_id)
        .unwrap()
        .1
        .lock()
        .unwrap()
        .remove(&(1, 10));
    let mut c = SnodeClient::from_map(&anchor, stale_map.clone())
        .expect("client")
        .with_timeout_ms(2_000);
    assert_eq!(c.repair_ec(1, 10, 4, 2, 4096).expect("repair_ec stale"), 1);
    assert!(c.map().map_epoch >= 10);

    // 4. delete_ec refreshes stale map and succeeds; repeat preserves CODE_NOT_FOUND.
    let mut c = SnodeClient::from_map(&anchor, stale_map.clone())
        .expect("client")
        .with_timeout_ms(2_000);
    assert_eq!(c.delete_ec(1, 10, 4, 2, 4096).expect("delete_ec stale"), 6);
    assert!(c.map().map_epoch >= 10);
    assert_delete_not_found(
        c.delete_ec(1, 10, 4, 2, 4096).expect_err("not found"),
        "delete_ec mock",
    );

    // 5. put_ulrc, get_ulrc, get_range_ulrc, repair_ulrc, delete_ulrc all refresh stale map.
    let mut c = SnodeClient::from_map(&anchor, stale_map.clone())
        .expect("client")
        .with_timeout_ms(2_000);
    assert_eq!(
        c.put_ulrc(2, 20, &data, 3, 2, 1, 4096)
            .expect("put_ulrc stale"),
        6
    );
    let mut c = SnodeClient::from_map(&anchor, stale_map.clone())
        .expect("client")
        .with_timeout_ms(2_000);
    assert_eq!(
        c.get_ulrc(2, 20, 3, 2, 1, 4096).expect("get_ulrc stale"),
        data
    );
    let mut c = SnodeClient::from_map(&anchor, stale_map.clone())
        .expect("client")
        .with_timeout_ms(2_000);
    assert_eq!(
        c.get_range_ulrc(2, 20, 100, 4096, 3, 2, 1, 4096)
            .expect("get_range_ulrc stale"),
        &data[100..4196]
    );
    let utargets = place_chunk(&fresh_map, 2, 20, &ulrc321).expect("place ulrc");
    stores
        .iter()
        .find(|(nid, _)| *nid == utargets[0].node_id)
        .unwrap()
        .1
        .lock()
        .unwrap()
        .remove(&(2, 20));
    let mut c = SnodeClient::from_map(&anchor, stale_map.clone())
        .expect("client")
        .with_timeout_ms(2_000);
    assert_eq!(
        c.repair_ulrc(2, 20, 3, 2, 1, 4096)
            .expect("repair_ulrc stale"),
        1
    );
    assert!(c.map().map_epoch >= 10);
    let mut c = SnodeClient::from_map(&anchor, stale_map)
        .expect("client")
        .with_timeout_ms(2_000);
    assert_eq!(
        c.delete_ulrc(2, 20, 3, 2, 1, 4096)
            .expect("delete_ulrc stale"),
        6
    );
    assert_delete_not_found(
        c.delete_ulrc(2, 20, 3, 2, 1, 4096).expect_err("not found"),
        "delete_ulrc mock",
    );

    stop.store(true, Ordering::Relaxed);
    for j in joins {
        j.join().expect("join mock");
    }
    cnode.stop();
    cnode.join();
}
