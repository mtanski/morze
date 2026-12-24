//! End-to-end tests for per-pool implicit `encoding_id` subpool tags,
//! PG-filtered listing (`OP_POOL_LIST_PG = 0x1F`), and zero-copy retagging
//! (`OP_POOL_RETAG = 0x20`) against real multi-lane `ExtentFs` `snode` binaries.

use std::net::{SocketAddr, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use cnode::map::{ChunkId, PoolPolicy, ProtectionSpec};
use cnode::placement::{chunk_pg, place_chunk};
use cnode::wire::{Anchor, AnchorPeer};
use cnode_server::node::{CnodeConfig, CnodeHandle, CnodeServer};
use diskio::{format_extent_store, DeviceClass, ExtentFormatConfig, FlushPolicy};
use morze_cnode_client::CnodeClient;
use morze_snode_client::{
    SnodeClient, SnodeClientError, CODE_NOT_FOUND, CODE_STALE_EPOCH, ENCODING_ID_ANY,
    OP_POOL_LIST_PG, OP_POOL_RETAG,
};
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{Event, Reply};
use shinkansen::transport::Budget;
use tempfile::TempDir;

const CODE_BAD_REQUEST: u16 = 0x0004;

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

fn spawn_multilane_snode(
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
            "2",
            "--device-flush",
            "durable",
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
        .expect("spawn multi-lane snode --device")
}

struct TestCluster {
    _tmp: TempDir,
    snode_bin: PathBuf,
    anchor: Anchor,
    anchor_path: PathBuf,
    _cnode: CnodeHandle,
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

        let mut children = Vec::new();
        for node_id in 1..=node_count {
            let port = free_udp_port();
            let img = tmp.path().join(format!("snode-{node_id}.img"));
            format_image(&img);
            let child = spawn_multilane_snode(&snode_bin, &img, &anchor_path, node_id, port);
            children.push((node_id, port, img, child));
        }

        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if let Ok(map) = cnode_client.get_map(0) {
                if map.nodes.len() == node_count as usize
                    && map.nodes.values().all(|n| !n.devices.is_empty())
                {
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "not all {node_count} multi-lane snode nodes registered"
            );
            thread::sleep(Duration::from_millis(50));
        }

        Self {
            _tmp: tmp,
            snode_bin,
            anchor,
            anchor_path,
            _cnode: cnode,
            cnode_client,
            snodes: ChildGuard(children),
        }
    }

    fn restart_node(&mut self, node_id: u64) {
        let entry = self
            .snodes
            .0
            .iter_mut()
            .find(|(id, _, _, _)| *id == node_id)
            .expect("node entry");
        let _ = entry.3.kill();
        let _ = entry.3.wait();
        let port = entry.1;
        let img = entry.2.clone();
        entry.3 = spawn_multilane_snode(&self.snode_bin, &img, &self.anchor_path, node_id, port);
        thread::sleep(Duration::from_millis(300));
    }

    fn addr_of(&self, node_id: u64) -> SocketAddr {
        let (_, port, _, _) = self
            .snodes
            .0
            .iter()
            .find(|(id, _, _, _)| *id == node_id)
            .expect("node entry");
        SocketAddr::from(([127, 0, 0, 1], *port))
    }

    fn stop(self) {
        drop(self.snodes);
    }
}

fn raw_rpc(addr: SocketAddr, op: u8, epoch: u64, payload: &[u8]) -> Result<Vec<u8>, u16> {
    let bearer = BatchIoUring::bind(SocketAddr::from(([127, 0, 0, 1], 0)), 65_507)
        .expect("bind udp");
    let mut sess = Session::client(bearer, Budget::new(32, 65_507), addr);
    let start = Instant::now();
    let mut req_id = None;
    loop {
        let now = start.elapsed().as_millis() as u64;
        if req_id.is_none() {
            if let Ok(id) = sess.submit_small(op, 0, epoch, payload, 5_000, now, true) {
                req_id = Some(id);
            }
        }
        for ev in sess.poll(now) {
            if let Event::Completed { request_id, reply } = ev {
                if Some(request_id) == req_id {
                    return match reply {
                        Reply::Ok { body } => Ok(body.to_vec()),
                        Reply::Err { code, .. } => Err(code),
                        _ => panic!("unexpected reply variant"),
                    };
                }
            }
        }
        assert!(start.elapsed() < Duration::from_secs(5), "raw_rpc timeout");
        thread::sleep(Duration::from_millis(5));
    }
}

fn wait_pool_sync(client: &mut SnodeClient, addr: SocketAddr, pool_id: u32, pg_count: u64) {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut last_err: String;
    loop {
        match client.list_pg_chunks_from_device(addr, pool_id, 0, pg_count, None, 0, 1) {
            Ok(_) => return,
            Err(e) => last_err = format!("{e:?}"),
        }
        assert!(
            Instant::now() < deadline,
            "snode {addr} failed to sync pool {pool_id} pg_count: last_err={last_err}"
        );
        thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn mixed_encodings_list_pg_retag_restart_and_errors() {
    let mut cluster = TestCluster::start(6, 0xE7A6_0001);
    let rep3 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let ec42 = ProtectionSpec::Ec {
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
    let pg_count = 4u64;
    let pool_id = 1u32;

    cluster
        .cnode_client
        .create_pool(
            pool_id,
            "mixed".to_string(),
            PoolPolicy {
                device_class: Some(DeviceClass::Nvme),
                failure_domain_level: "rack".to_string(),
                flush_policy: FlushPolicy::Durable { commit_ms: 0 },
                default_protection: rep3,
                allowed_protections: vec![rep3, ec42, ulrc321],
                max_bytes: None,
                domain_constraints: Vec::new(),
                is_meta: false,
            },
            pg_count,
        )
        .expect("create mixed pool");

    let mut client = SnodeClient::from_anchor(&cluster.anchor)
        .expect("snode client")
        .with_timeout_ms(5_000);
    client.refresh_map().expect("refresh map");
    let pool = &client.map().pools[&pool_id];
    assert_eq!(pool.encoding_id_for(&rep3), Some(0));
    assert_eq!(pool.encoding_id_for(&ec42), Some(1));
    assert_eq!(pool.encoding_id_for(&ulrc321), Some(2));

    for node_id in 1..=6 {
        wait_pool_sync(&mut client, cluster.addr_of(node_id), pool_id, pg_count);
    }

    // Write chunks with all three encodings into the same pool.
    // Pick IDs spanning a 256-carry boundary so bytewise sorting would fail.
    let rep_chunks: Vec<ChunkId> = vec![1, 255, 256, 257, 512];
    let ec_chunks: Vec<ChunkId> = vec![2, 100, 260, 513];
    let ulrc_chunks: Vec<ChunkId> = vec![3, 200, 261, 514];

    for &cid in &rep_chunks {
        let data = format!("rep-{cid}").into_bytes();
        client
            .put_replicated(pool_id, cid, &data, &rep3)
            .expect("put_replicated");
    }
    for &cid in &ec_chunks {
        let data = format!("ec-{cid}-payload-bytes").into_bytes();
        client
            .put_ec(pool_id, cid, &data, 4, 2, 4096)
            .expect("put_ec");
    }
    for &cid in &ulrc_chunks {
        let data = format!("ulrc-{cid}-payload-bytes").into_bytes();
        client
            .put_ulrc(pool_id, cid, &data, 3, 2, 1, 4096)
            .expect("put_ulrc");
    }

    // Verify per-device PG listing and encoding filter across multi-lane snode.
    let target_addr = cluster.addr_of(1);
    let target_node_id = 1u64;
    let map = client.map().clone();

    for pg_id in 0..pg_count {
        let mut want_all: Vec<(ChunkId, u8)> = Vec::new();
        for (cids, prot, enc_id) in [
            (&rep_chunks, &rep3, 0u8),
            (&ec_chunks, &ec42, 1u8),
            (&ulrc_chunks, &ulrc321, 2u8),
        ] {
            for &cid in cids {
                if chunk_pg(cid, pg_count) != pg_id {
                    continue;
                }
                let targets = place_chunk(&map, pool_id, cid, prot).expect("place_chunk");
                if targets.iter().any(|t| t.node_id == target_node_id) {
                    want_all.push((cid, enc_id));
                }
            }
        }
        want_all.sort_by_key(|&(cid, _)| cid);

        let got_all = client
            .list_pg_chunks_from_device(target_addr, pool_id, pg_id, pg_count, None, 0, 1024)
            .expect("list_pg all");
        assert_eq!(got_all, want_all, "pg {pg_id} unfiltered mismatch");

        for enc_id in 0..=2u8 {
            let want_enc: Vec<(ChunkId, u8)> = want_all
                .iter()
                .copied()
                .filter(|&(_, e)| e == enc_id)
                .collect();
            let got_enc = client
                .list_pg_chunks_from_device(
                    target_addr,
                    pool_id,
                    pg_id,
                    pg_count,
                    Some(enc_id),
                    0,
                    1024,
                )
                .expect("list_pg filtered");
            assert_eq!(got_enc, want_enc, "pg {pg_id} enc {enc_id} mismatch");
        }
    }

    // Also confirm 256-carry ascending order and exclusive cursor on a replicated chunk.
    let retag_cid = rep_chunks[0];
    let retag_pg = chunk_pg(retag_cid, pg_count);
    let retag_targets = place_chunk(&map, pool_id, retag_cid, &rep3).expect("place retag");
    let retag_node = retag_targets[0].node_id;
    let retag_addr = cluster.addr_of(retag_node);

    let (ver_before, body_before) = client
        .get_versioned_from_device(retag_addr, pool_id, retag_cid)
        .expect("get versioned before retag");
    assert_eq!(body_before, format!("rep-{retag_cid}").into_bytes());

    // Zero-copy retag 0 -> 2 preserves exact bytes & version and survives full snode restart.
    client
        .retag_chunk_on_device(retag_addr, pool_id, retag_cid, 2)
        .expect("retag 0 -> 2");

    let (ver_after, body_after) = client
        .get_versioned_from_device(retag_addr, pool_id, retag_cid)
        .expect("get versioned after retag");
    assert_eq!(ver_after, ver_before);
    assert_eq!(body_after, body_before);

    let got_enc2 = client
        .list_pg_chunks_from_device(retag_addr, pool_id, retag_pg, pg_count, Some(2), 0, 1024)
        .expect("list_pg enc 2 after retag");
    assert!(got_enc2.contains(&(retag_cid, 2)));
    let got_enc0 = client
        .list_pg_chunks_from_device(retag_addr, pool_id, retag_pg, pg_count, Some(0), 0, 1024)
        .expect("list_pg enc 0 after retag");
    assert!(!got_enc0.iter().any(|&(c, _)| c == retag_cid));

    // Restart the retagged snode and verify persistence across reopen.
    cluster.restart_node(retag_node);
    let mut client = SnodeClient::from_anchor(&cluster.anchor)
        .expect("snode client after restart")
        .with_timeout_ms(5_000);
    client.refresh_map().expect("refresh map after restart");
    wait_pool_sync(&mut client, retag_addr, pool_id, pg_count);

    let (ver_restart, body_restart) = client
        .get_versioned_from_device(retag_addr, pool_id, retag_cid)
        .expect("get versioned after restart");
    assert_eq!(ver_restart, ver_before);
    assert_eq!(body_restart, body_before);

    let got_enc2_restart = client
        .list_pg_chunks_from_device(retag_addr, pool_id, retag_pg, pg_count, Some(2), 0, 1024)
        .expect("list_pg enc 2 after restart");
    assert!(got_enc2_restart.contains(&(retag_cid, 2)));

    // Missing chunk retag returns CODE_NOT_FOUND.
    let err = client
        .retag_chunk_on_device(retag_addr, pool_id, 0xDEAD_BEEF_u128, 1)
        .expect_err("missing chunk retag must fail");
    assert!(
        matches!(err, SnodeClientError::Rpc { code, .. } if code == CODE_NOT_FOUND),
        "expected CODE_NOT_FOUND, got {err:?}"
    );

    // Malformed OP_POOL_LIST_PG requests return CODE_BAD_REQUEST.
    let make_list_pg = |pg_id: u64, pg_count: u64| {
        let mut v = Vec::with_capacity(41);
        v.extend_from_slice(&pool_id.to_le_bytes());
        v.extend_from_slice(&pg_id.to_le_bytes());
        v.extend_from_slice(&pg_count.to_le_bytes());
        v.push(ENCODING_ID_ANY);
        v.extend_from_slice(&0u128.to_le_bytes());
        v.extend_from_slice(&10u32.to_le_bytes());
        v
    };
    assert_eq!(
        raw_rpc(retag_addr, OP_POOL_LIST_PG, 0, &[0u8; 40]).unwrap_err(),
        CODE_BAD_REQUEST
    );
    assert_eq!(
        raw_rpc(retag_addr, OP_POOL_LIST_PG, 0, &make_list_pg(0, 0)).unwrap_err(),
        CODE_BAD_REQUEST
    );
    assert_eq!(
        raw_rpc(retag_addr, OP_POOL_LIST_PG, 0, &make_list_pg(0, 3)).unwrap_err(),
        CODE_BAD_REQUEST
    );
    assert_eq!(
        raw_rpc(retag_addr, OP_POOL_LIST_PG, 0, &make_list_pg(4, 4)).unwrap_err(),
        CODE_BAD_REQUEST
    );

    // Stale epoch on OP_POOL_RETAG returns CODE_STALE_EPOCH.
    let mut stale_retag = [0u8; 21];
    stale_retag[0..4].copy_from_slice(&pool_id.to_le_bytes());
    stale_retag[4..20].copy_from_slice(&retag_cid.to_le_bytes());
    stale_retag[20] = 1;
    assert_eq!(
        raw_rpc(retag_addr, OP_POOL_RETAG, 0, &stale_retag).unwrap_err(),
        CODE_STALE_EPOCH
    );

    cluster.stop();
}
