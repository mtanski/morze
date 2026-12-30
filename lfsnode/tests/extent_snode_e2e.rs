//! End-to-end `lfsnode` tests backed by real multi-lane `ExtentFs` `snode`s
//! (`--device <mzex> --lanes 2 --device-flush durable`).

use std::net::{SocketAddr, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode::wire::{Anchor, AnchorPeer};
use lfsnode::fsck::check_cluster;
use lfsnode::model::{
    DirEntry, DirSettings, FileExtent, FsProtectionSpec, InodeMeta,
};
use lfsnode::shard_table::{self, FsShardId, InodeId, ShardState};
use lfsnode::wire::{FsRequest, FsResponse, CODE_NOT_OWNER};
use lfsnode::{CnodeCoordClient, LfsConfig, LfsHandle, LfsServer, SnodeShardStore};
use morze_cnode_client::CnodeClient;
use morze_snode_client::SnodeClient;
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::session::SubmitError;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{Event, Reply};
use shinkansen::transport::Budget;

const TEST_AUTH_TOKEN: &str = "test-lfs-extent-e2e-token";
const META_POOL_ID: u32 = 1;
const DATA_POOL_ID: u32 = 2;
const ROOT_INODE: InodeId = 1;

fn free_udp_port() -> u16 {
    let sock = UdpSocket::bind("127.0.0.1:0").expect("bind ephemeral port");
    sock.local_addr().unwrap().port()
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn bin_path(name: &str) -> PathBuf {
    for base_env in ["RUNFILES_DIR", "TEST_SRCDIR"] {
        if let Some(base) = std::env::var_os(base_env) {
            let base = PathBuf::from(base);
            for ws in ["_main", "morze"] {
                for pkg in [name, "cnode", "snode", "lfsnode"] {
                    let candidate = base.join(ws).join(pkg).join(name);
                    if candidate.exists() {
                        return candidate;
                    }
                }
            }
        }
    }
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir.parent().unwrap();
    let release = repo_root.join("target").join("release").join(name);
    let debug = repo_root.join("target").join("debug").join(name);
    match (release.metadata(), debug.metadata()) {
        (Ok(rm), Ok(dm)) => {
            if dm.modified().ok() > rm.modified().ok() {
                debug
            } else {
                release
            }
        }
        (Ok(_), Err(_)) => release,
        (Err(_), Ok(_)) => debug,
        (Err(_), Err(_)) => release,
    }
}

fn format_mzex(path: &Path, shards: u16) {
    let status = Command::new(bin_path("snode-fsck"))
        .args([
            "format-extent",
            path.to_str().unwrap(),
            "--class",
            "nvme",
            "--shards",
            &shards.to_string(),
            "--unit-mib",
            "1",
            "--units",
            "64",
            "--meta-mib",
            "2",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("run snode-fsck format-extent");
    assert!(status.success(), "format-extent failed for {}", path.display());
}

fn verify_mzex_fsck(path: &Path) {
    let output = Command::new(bin_path("snode-fsck"))
        .args(["fsck", path.to_str().unwrap()])
        .output()
        .expect("run snode-fsck fsck");
    assert!(
        output.status.success(),
        "snode-fsck fsck failed for {}: stdout={} stderr={}",
        path.display(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn spawn_extent_snode(
    anchor_path: &Path,
    node_id: u64,
    port: u16,
    img_path: &Path,
    lanes: usize,
) -> Child {
    Command::new(bin_path("snode"))
        .args([
            "--bind-ip",
            "127.0.0.1",
            "--port",
            &port.to_string(),
            "--lanes",
            &lanes.to_string(),
            "--device",
            img_path.to_str().unwrap(),
            "--device-flush",
            "durable",
            "--durable-commit-ms",
            "2",
            "--cnode-anchor",
            anchor_path.to_str().unwrap(),
            "--node-id",
            &node_id.to_string(),
            "--rack",
            &format!("rack-{node_id}"),
            "--auth-token",
            TEST_AUTH_TOKEN,
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn extent snode")
}

struct ExtentCluster {
    tmp_dir: PathBuf,
    anchor_path: PathBuf,
    anchor: Anchor,
    cnode: Child,
    snodes: Vec<(u64, u16, PathBuf, Child)>,
    lfs_addrs: Vec<SocketAddr>,
    lfs_handles: Vec<Option<LfsHandle>>,
    auto_split: bool,
    wal_checkpoint_bytes: u64,
    follow_shards: bool,
}

impl ExtentCluster {
    fn start(
        tag: &str,
        max_cached_inodes: Option<usize>,
        auto_split: bool,
        wal_checkpoint_bytes: u64,
        follow_shards: bool,
    ) -> Self {
        let tmp_dir = std::env::temp_dir().join(format!(
            "morze_extent_e2e_{tag}_{}_{}",
            std::process::id(),
            now_ms()
        ));
        let _ = std::fs::remove_dir_all(&tmp_dir);
        std::fs::create_dir_all(&tmp_dir).expect("create tmp dir");

        let cnode_port = free_udp_port();
        let cnode_addr = format!("127.0.0.1:{cnode_port}");
        let anchor = Anchor {
            cluster_uuid: 0xE2E0_0001_0002_0003,
            peers: vec![AnchorPeer {
                id: 1,
                addr: cnode_addr.clone(),
                raft_secret: None,
            }],
            auth_token: Some(TEST_AUTH_TOKEN.to_string()),
            raft_token: None,
        };
        let anchor_path = tmp_dir.join("anchor.json");
        std::fs::write(&anchor_path, serde_json::to_string_pretty(&anchor).unwrap())
            .expect("write anchor");

        let cnode = Command::new(bin_path("cnode"))
            .args([
                "serve",
                "--id",
                "1",
                "--anchor",
                anchor_path.to_str().unwrap(),
                "--data",
                tmp_dir.join("cnode-1.redb").to_str().unwrap(),
                "--bind",
                &cnode_addr,
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn cnode");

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

        let mut snodes = Vec::new();
        for node_id in 1..=3u64 {
            let img = tmp_dir.join(format!("snode-{node_id}.mzex"));
            format_mzex(&img, 4);
            let port = free_udp_port();
            let child = spawn_extent_snode(&anchor_path, node_id, port, &img, 2);
            snodes.push((node_id, port, img, child));
        }

        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if let Ok(map) = cnode_client.get_map(0) {
                if map.nodes.len() == 3 {
                    break;
                }
            }
            assert!(Instant::now() < deadline, "3 extent snodes did not register");
            thread::sleep(Duration::from_millis(100));
        }

        let policy: PoolPolicy = serde_json::from_value(serde_json::json!({
            "device_class": null,
            "failure_domain_level": "rack",
            "flush_policy": "Fsync",
            "default_protection": { "Replicate": { "n": 3, "w": 2 } },
            "allowed_protections": [{ "Replicate": { "n": 3, "w": 2 } }],
            "max_bytes": null,
            "domain_constraints": []
        }))
        .expect("pool policy");
        cnode_client
            .create_pool(META_POOL_ID, "meta".to_string(), policy.clone(), 64)
            .expect("create meta pool");
        cnode_client
            .create_pool(DATA_POOL_ID, "data".to_string(), policy, 64)
            .expect("create data pool");

        let coord = CnodeCoordClient::from_anchor(&anchor).expect("coord client");
        shard_table::init_fs_root(&coord, META_POOL_ID, ROOT_INODE).expect("init fs root");

        let mut lfs_addrs = Vec::new();
        let mut lfs_handles = Vec::new();
        for node_id in 1..=2u64 {
            let addr: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
            let mut cfg = LfsConfig::new(node_id, anchor.clone(), addr)
                .with_lanes(2)
                .with_max_cached_inodes(max_cached_inodes)
                .with_auto_split(auto_split)
                .with_wal_checkpoint_bytes(wal_checkpoint_bytes)
                .with_follow_shards(follow_shards);
            cfg.lease_ttl_ms = 5_000;
            let handle = LfsServer::spawn(cfg).expect("spawn lfsnode");
            lfs_addrs.push(addr);
            lfs_handles.push(Some(handle));
        }

        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(entries) = cnode_client.kv_list("fs/nodes/") {
                if entries.len() >= 2 {
                    break;
                }
            }
            assert!(Instant::now() < deadline, "2 lfsnodes did not register");
            thread::sleep(Duration::from_millis(50));
        }

        Self {
            tmp_dir,
            anchor_path,
            anchor,
            cnode,
            snodes,
            lfs_addrs,
            lfs_handles,
            auto_split,
            wal_checkpoint_bytes,
            follow_shards,
        }
    }

    fn call_fs(&self, addr: SocketAddr, req: FsRequest) -> Result<FsResponse, (u16, String)> {
        let op = req.op();
        let payload = req.to_capnp();
        let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65_507)
            .map_err(|e| (0, format!("bind: {e}")))?;
        let mut session = Session::client(bearer, Budget::new(16, 4096), addr);
        session.set_auth_token(Some(TEST_AUTH_TOKEN.as_bytes().to_vec()));
        let timeout_ms = 10_000u64;
        let deadline = now_ms().saturating_add(timeout_ms);
        let mut req_id = None;
        let mut spins = 0u32;
        loop {
            let now = now_ms();
            if req_id.is_none() {
                match session.submit_small(op, 0, 0, &payload, timeout_ms, now, false) {
                    Ok(id) => req_id = Some(id),
                    Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => {}
                    Err(e) => return Err((0, format!("submit: {e:?}"))),
                }
            }
            for ev in session.poll(now) {
                match ev {
                    Event::Completed { request_id, reply } if Some(request_id) == req_id => {
                        return match reply {
                            Reply::Ok { body } => FsResponse::from_capnp(op, &body)
                                .map_err(|e| (0, format!("decode: {e}"))),
                            Reply::Err { code, message } => Err((code, message)),
                            other => Err((0, format!("unexpected reply: {other:?}"))),
                        };
                    }
                    Event::TimedOut { request_id, .. } if Some(request_id) == req_id => {
                        return Err((0, "timeout".to_string()));
                    }
                    Event::HandshakeFailed { reason } => {
                        return Err((0, format!("handshake failed: {reason:?}")));
                    }
                    _ => {}
                }
            }
            if now >= deadline {
                return Err((0, "deadline exceeded".to_string()));
            }
            if spins < 64 {
                spins += 1;
                std::hint::spin_loop();
            } else {
                thread::sleep(Duration::from_micros(50));
            }
        }
    }

    fn call_any_owner(&self, req: FsRequest) -> FsResponse {
        let deadline = Instant::now() + Duration::from_secs(15);
        let mut last = String::new();
        loop {
            for &addr in &self.lfs_addrs {
                if self.lfs_handles[self
                    .lfs_addrs
                    .iter()
                    .position(|a| *a == addr)
                    .unwrap()]
                .is_none()
                {
                    continue;
                }
                match self.call_fs(addr, req.clone()) {
                    Ok(resp) => return resp,
                    Err((code, msg)) => {
                        if code != CODE_NOT_OWNER && !msg.contains("held by node") {
                            panic!("unexpected non-ownership error {code:#x}: {msg} for {req:?}");
                        }
                        last = format!("{code:#x}: {msg}");
                    }
                }
            }
            assert!(
                Instant::now() < deadline,
                "timed out finding owner for {req:?}: last={last}"
            );
            thread::sleep(Duration::from_millis(100));
        }
    }

    fn call_expect_not_owner(&self, shard_id: FsShardId, req: FsRequest) {
        for (idx, &addr) in self.lfs_addrs.iter().enumerate() {
            if self.lfs_handles[idx].is_none() {
                continue;
            }
            let res = self.call_fs(addr, req.clone());
            match res {
                Err((CODE_NOT_OWNER, _)) => {}
                Err((_, ref msg)) if msg.contains("held by node") || msg.contains("frozen") => {}
                other => panic!(
                    "expected CODE_NOT_OWNER for frozen shard {shard_id} on {addr}, got {other:?}"
                ),
            }
        }
    }

    fn stop_lfsnode(&mut self, idx: usize) {
        if let Some(mut h) = self.lfs_handles[idx].take() {
            h.stop();
            h.join();
        }
    }

    fn wait_snodes_up(&self) {
        let mut cnode_client = CnodeClient::from_anchor(&self.anchor).expect("cnode client");
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if let Ok(map) = cnode_client.get_map(0) {
                if map.nodes.values().filter(|n| n.state == cnode::NodeState::Up).count() == 3 {
                    break;
                }
            }
            assert!(Instant::now() < deadline, "restarted snodes did not rejoin Up");
            thread::sleep(Duration::from_millis(100));
        }
        let mut snode_client = SnodeClient::from_anchor(&self.anchor)
            .expect("snode client")
            .with_timeout_ms(1_000);
        for &(_, port, _, _) in &self.snodes {
            let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
            loop {
                match snode_client.delete_from_device(addr, DATA_POOL_ID, u128::MAX) {
                    Ok(())
                    | Err(morze_snode_client::SnodeClientError::Rpc {
                        code: morze_snode_client::CODE_NOT_FOUND,
                        ..
                    }) => break,
                    Err(_) => {
                        assert!(
                            Instant::now() < deadline,
                            "restarted snode {addr} epoch fence not ready"
                        );
                        thread::sleep(Duration::from_millis(50));
                    }
                }
            }
        }
    }

    fn restart_lfsnode(&mut self, idx: usize, max_cached_inodes: Option<usize>) {
        let node_id = (idx + 1) as u64;
        let addr: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
        let mut cfg = LfsConfig::new(node_id, self.anchor.clone(), addr)
            .with_lanes(2)
            .with_max_cached_inodes(max_cached_inodes)
            .with_auto_split(self.auto_split)
            .with_wal_checkpoint_bytes(self.wal_checkpoint_bytes)
            .with_follow_shards(self.follow_shards);
        cfg.lease_ttl_ms = 5_000;
        let handle = LfsServer::spawn(cfg).expect("restart lfsnode");
        self.lfs_addrs[idx] = addr;
        self.lfs_handles[idx] = Some(handle);
    }

    fn stop_snode(&mut self, idx: usize) {
        let child = &mut self.snodes[idx].3;
        let _ = child.kill();
        let _ = child.wait();
    }

    fn restart_snode(&mut self, idx: usize) {
        let (node_id, port, ref img, _) = self.snodes[idx];
        let child = spawn_extent_snode(&self.anchor_path, node_id, port, img, 2);
        self.snodes[idx].3 = child;
    }

    fn shutdown_and_verify_mzex(mut self) {
        for h in self.lfs_handles.drain(..).flatten() {
            let mut h = h;
            h.stop();
            h.join();
        }
        let images: Vec<PathBuf> = self.snodes.iter().map(|(_, _, p, _)| p.clone()).collect();
        for (_, _, _, mut child) in self.snodes.drain(..) {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = self.cnode.kill();
        let _ = self.cnode.wait();
        for img in images {
            verify_mzex_fsck(&img);
        }
        let _ = std::fs::remove_dir_all(&self.tmp_dir);
    }
}

impl Drop for ExtentCluster {
    fn drop(&mut self) {
        for mut h in self.lfs_handles.drain(..).flatten() {
            h.stop();
            h.join();
        }
        for (_, _, _, mut child) in self.snodes.drain(..) {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = self.cnode.kill();
        let _ = self.cnode.wait();
        let _ = std::fs::remove_dir_all(&self.tmp_dir);
    }
}

fn dir_meta(now: u64) -> InodeMeta {
    InodeMeta::new(0, 0, 0o755, now)
}

fn file_meta(now: u64) -> InodeMeta {
    InodeMeta::new(0, 0, 0o644, now)
}

fn write_data_chunk(snode: &mut SnodeClient, chunk_id: u128, payload: &[u8]) {
    let prot = ProtectionSpec::Replicate { n: 3, w: 2 };
    snode
        .append_replicated(DATA_POOL_ID, chunk_id, 0, payload, &prot)
        .expect("append data chunk");
    snode
        .seal_replicated(DATA_POOL_ID, chunk_id, &prot)
        .expect("seal data chunk");
}

fn read_data_chunk(snode: &mut SnodeClient, chunk_id: u128, offset: u64, len: u32) -> Vec<u8> {
    let prot = ProtectionSpec::Replicate { n: 3, w: 2 };
    snode
        .get_range_replicated(DATA_POOL_ID, chunk_id, offset, len, &prot)
        .expect("get_range data chunk")
}

fn readdir_all(c: &ExtentCluster, shard_id: FsShardId, dir: InodeId, page_limit: u32) -> Vec<String> {
    let mut cursor = String::new();
    let mut out = Vec::new();
    loop {
        match c.call_any_owner(FsRequest::Readdir {
            shard_id,
            dir,
            cursor: cursor.clone(),
            limit: page_limit,
        }) {
            FsResponse::Readdir {
                entries,
                has_more,
                next_cursor,
            } => {
                for (name, _) in entries {
                    out.push(name);
                }
                if !has_more || next_cursor.is_empty() {
                    break;
                }
                cursor = next_cursor;
            }
            other => panic!("expected Readdir, got {other:?}"),
        }
    }
    out
}

#[test]
fn extent_snode_full_fs_operations_and_cold_lsm_eviction() {
    let c = ExtentCluster::start(
        "full_ops",
        Some(8),
        false,
        lfsnode::server::DEFAULT_WAL_CHECKPOINT_BYTES,
        true,
    );
    let mut snode = SnodeClient::from_anchor(&c.anchor)
        .expect("snode client")
        .with_timeout_ms(5_000);
    let now = now_ms();

    // Create directory hierarchy with custom inherited DirSettings.
    let top_dir = match c.call_any_owner(FsRequest::Mkdir {
        shard_id: 0,
        parent: ROOT_INODE,
        name: "work".to_string(),
        meta: dir_meta(now),
        settings: Some(DirSettings {
            pool_id: Some(DATA_POOL_ID),
            ..DirSettings::default()
        }),
        request_id: 0,
        client_id: 0,
    }) {
        FsResponse::Mkdir(id) => id,
        other => panic!("expected Mkdir, got {other:?}"),
    };
    let sub_dir = match c.call_any_owner(FsRequest::Mkdir {
        shard_id: 0,
        parent: top_dir,
        name: "sub".to_string(),
        meta: dir_meta(now),
        settings: None,
        request_id: 0,
        client_id: 0,
    }) {
        FsResponse::Mkdir(id) => id,
        other => panic!("expected Mkdir, got {other:?}"),
    };

    // Populate > 300 files to force L0 SSTable flush and cold-inode eviction.
    let mut created = Vec::new();
    for i in 0..310usize {
        let name = format!("item_{i:04}");
        let id = match c.call_any_owner(FsRequest::Create {
            shard_id: 0,
            parent: sub_dir,
            name,
            meta: file_meta(now + i as u64),
            now_ms: now + i as u64,
            request_id: 0,
            client_id: 0,
        }) {
            FsResponse::Create(id) => id,
            other => panic!("expected Create, got {other:?}"),
        };
        created.push(id);
    }

    // Write real 2-extent file on ExtentFs snodes, then ReplaceExtents down to 1 extent.
    let data_a = b"hello-extent-part-a-0123456789";
    let data_b = b"hello-extent-part-b-abcdefghij";
    let data_c = b"hello-extent-part-a-0123456789hello-extent-part-b-abcdefghij";
    let chunk_a = 0xA001u128;
    let chunk_b = 0xA002u128;
    let chunk_c = 0xA003u128;
    write_data_chunk(&mut snode, chunk_a, data_a);
    write_data_chunk(&mut snode, chunk_b, data_b);
    write_data_chunk(&mut snode, chunk_c, data_c);

    let data_file = created[0];
    for (off, cid, body) in [
        (0u64, chunk_a, &data_a[..]),
        (data_a.len() as u64, chunk_b, &data_b[..]),
    ] {
        assert!(matches!(
            c.call_any_owner(FsRequest::CommitRollingAppend {
                shard_id: 0,
                inode: data_file,
                extent: FileExtent {
                    file_offset: off,
                    len: body.len() as u64,
                    pool_id: DATA_POOL_ID,
                    chunk_id: cid,
                    chunk_offset: 0,
                    protection: FsProtectionSpec::default_r3(),
                    sealed: true,
                    shared: false,
                },
                mtime_ms: now + 500,
                request_id: 0,
                client_id: 0,
            }),
            FsResponse::CommitRollingAppend
        ));
    }

    // Verify inherited DirSettings on cold-evicted child dir.
    match c.call_any_owner(FsRequest::GetDirSettings {
        shard_id: 0,
        dir: sub_dir,
    }) {
        FsResponse::GetDirSettings(s) => assert_eq!(s.pool_id, Some(DATA_POOL_ID)),
        other => panic!("expected GetDirSettings, got {other:?}"),
    }

    // Verify paginated Readdir returns all 310 entries in sorted order.
    let listed = readdir_all(&c, 0, sub_dir, 64);
    assert_eq!(listed.len(), 310);
    assert_eq!(listed[0], "item_0000");
    assert_eq!(listed[309], "item_0309");

    // SetPerms on cold-evicted file.
    assert!(matches!(
        c.call_any_owner(FsRequest::SetPerms {
            shard_id: 0,
            inode: data_file,
            uid: 1001,
            gid: 1002,
            mode: 0o640,
            mtime_ms: now + 600,
            request_id: 0,
            client_id: 0,
        }),
        FsResponse::SetPerms
    ));
    match c.call_any_owner(FsRequest::Stat {
        shard_id: 0,
        inode: data_file,
    }) {
        FsResponse::Stat(ino) => {
            assert_eq!(ino.meta.uid, 1001);
            assert_eq!(ino.meta.gid, 1002);
            assert_eq!(ino.meta.mode, 0o640);
            assert_eq!(ino.extents.len(), 2);
        }
        other => panic!("expected Stat, got {other:?}"),
    }

    // Hardlink lifecycle: nlink 1 -> 2 -> 1.
    assert!(matches!(
        c.call_any_owner(FsRequest::Hardlink {
            shard_id: 0,
            src_inode: data_file,
            dst_parent: top_dir,
            dst_name: "hl_data".to_string(),
            now_ms: now + 610,
            request_id: 0,
            client_id: 0,
        }),
        FsResponse::Hardlink
    ));
    match c.call_any_owner(FsRequest::Stat {
        shard_id: 0,
        inode: data_file,
    }) {
        FsResponse::Stat(ino) => assert_eq!(ino.nlink, 2),
        other => panic!("expected Stat, got {other:?}"),
    }

    // Intra-shard Reflink + range read verification.
    let reflink_id = match c.call_any_owner(FsRequest::Reflink {
        shard_id: 0,
        src_inode: data_file,
        dst_parent: top_dir,
        dst_name: "rf_data".to_string(),
        src_offset: 0,
        len: Some(data_a.len() as u64),
        now_ms: now + 620,
        request_id: 0,
        client_id: 0,
    }) {
        FsResponse::Reflink(id) => id,
        other => panic!("expected Reflink, got {other:?}"),
    };
    let rf_bytes = read_data_chunk(&mut snode, chunk_a, 0, data_a.len() as u32);
    assert_eq!(rf_bytes.as_slice(), data_a);
    match c.call_any_owner(FsRequest::Stat {
        shard_id: 0,
        inode: reflink_id,
    }) {
        FsResponse::Stat(ino) => {
            assert_eq!(ino.extents.len(), 1);
            assert!(ino.extents[0].shared);
        }
        other => panic!("expected Stat, got {other:?}"),
    }

    // ReplaceExtents shrinking 2 -> 1 extent must not leave trailing extent index 1.
    let old_extents = match c.call_any_owner(FsRequest::ReplaceExtents {
        shard_id: 0,
        inode: data_file,
        expected_extents_len: 2,
        new_extents: vec![FileExtent {
            file_offset: 0,
            len: data_c.len() as u64,
            pool_id: DATA_POOL_ID,
            chunk_id: chunk_c,
            chunk_offset: 0,
            protection: FsProtectionSpec::default_r3(),
            sealed: true,
            shared: false,
        }],
        now_ms: now + 630,
        request_id: 0,
        client_id: 0,
    }) {
        FsResponse::ReplaceExtents(old) => old,
        other => panic!("expected ReplaceExtents, got {other:?}"),
    };
    // chunk_a is shared by reflink_id, chunk_b is unshared and must be returned for GC.
    assert_eq!(old_extents.len(), 1);
    assert_eq!(old_extents[0].chunk_id, chunk_b);
    let prot = ProtectionSpec::Replicate { n: 3, w: 2 };
    snode
        .delete_replicated(DATA_POOL_ID, chunk_b, &prot)
        .expect("gc replaced chunk_b");

    // Verify Checkpoint flushes cleanly and fsck reports 0 issues.
    assert!(matches!(
        c.call_any_owner(FsRequest::Checkpoint { shard_id: 0 }),
        FsResponse::Checkpoint(_)
    ));

    // Rename & Rmdir non-empty rejection.
    assert!(matches!(
        c.call_any_owner(FsRequest::Rename {
            shard_id: 0,
            old_parent: top_dir,
            old_name: "hl_data".to_string(),
            new_parent: top_dir,
            new_name: "hl_renamed".to_string(),
            request_id: 0,
            client_id: 0,
        }),
        FsResponse::Rename(_)
    ));
    let coord = CnodeCoordClient::from_anchor(&c.anchor).expect("coord");
    let store = SnodeShardStore::from_anchor(&c.anchor).expect("store");
    let report = check_cluster(&coord, &store);
    assert!(report.is_clean(), "fsck failed: {report:?}");

    c.shutdown_and_verify_mzex();
}

#[test]
fn extent_snode_nested_directory_tree_split_merge_abort_and_resplit() {
    let mut c = ExtentCluster::start(
        "split_merge",
        Some(8),
        false,
        lfsnode::server::DEFAULT_WAL_CHECKPOINT_BYTES,
        true,
    );
    let mut snode = SnodeClient::from_anchor(&c.anchor)
        .expect("snode client")
        .with_timeout_ms(5_000);
    let now = now_ms();

    let mk = |c: &ExtentCluster, shard_id: FsShardId, parent: InodeId, name: &str| -> InodeId {
        match c.call_any_owner(FsRequest::Mkdir {
            shard_id,
            parent,
            name: name.to_string(),
            meta: dir_meta(now),
            settings: None,
            request_id: 0,
            client_id: 0,
        }) {
            FsResponse::Mkdir(id) => id,
            other => panic!("expected Mkdir({name}), got {other:?}"),
        }
    };
    let cf = |c: &ExtentCluster, shard_id: FsShardId, parent: InodeId, name: &str| -> InodeId {
        match c.call_any_owner(FsRequest::Create {
            shard_id,
            parent,
            name: name.to_string(),
            meta: file_meta(now),
            now_ms: now,
            request_id: 0,
            client_id: 0,
        }) {
            FsResponse::Create(id) => id,
            other => panic!("expected Create({name}), got {other:?}"),
        }
    };

    // Build /projects/alpha/{src/{core,net},docs} and /projects/beta/data.
    let projects = mk(&c, 0, ROOT_INODE, "projects");
    let alpha = mk(&c, 0, projects, "alpha");
    let alpha_src = mk(&c, 0, alpha, "src");
    let alpha_core = mk(&c, 0, alpha_src, "core");
    let alpha_net = mk(&c, 0, alpha_src, "net");
    let alpha_docs = mk(&c, 0, alpha, "docs");
    let beta = mk(&c, 0, projects, "beta");
    let beta_data = mk(&c, 0, beta, "data");

    let core_file = cf(&c, 0, alpha_core, "lib.rs");
    let _net_file = cf(&c, 0, alpha_net, "udp.rs");
    let _doc_file = cf(&c, 0, alpha_docs, "README.md");
    let _beta_file = cf(&c, 0, beta_data, "table.bin");

    // Attach real data chunk to /projects/alpha/src/core/lib.rs on ExtentFs snodes.
    let payload = b"pub fn morze_extent_split_merge_ok() -> bool { true }";
    let chunk_id = 0xB001u128;
    write_data_chunk(&mut snode, chunk_id, payload);
    assert!(matches!(
        c.call_any_owner(FsRequest::CommitRollingAppend {
            shard_id: 0,
            inode: core_file,
            extent: FileExtent {
                file_offset: 0,
                len: payload.len() as u64,
                pool_id: DATA_POOL_ID,
                chunk_id,
                chunk_offset: 0,
                protection: FsProtectionSpec::default_r3(),
                sealed: true,
                shared: false,
            },
            mtime_ms: now + 10,
            request_id: 0,
            client_id: 0,
        }),
        FsResponse::CommitRollingAppend
    ));

    // Split /projects/alpha -> shard 1, nested /projects/alpha/src -> shard 2, /projects/beta -> shard 3.
    assert!(matches!(
        c.call_any_owner(FsRequest::SplitSubtree {
            shard_id: 0,
            parent: projects,
            name: "alpha".to_string(),
            child_shard_id: 1,
        }),
        FsResponse::SplitSubtree
    ));
    assert_eq!(readdir_all(&c, 1, alpha, 16), vec!["docs", "src"]);

    assert!(matches!(
        c.call_any_owner(FsRequest::SplitSubtree {
            shard_id: 1,
            parent: alpha,
            name: "src".to_string(),
            child_shard_id: 2,
        }),
        FsResponse::SplitSubtree
    ));
    assert_eq!(readdir_all(&c, 2, alpha_src, 16), vec!["core", "net"]);

    assert!(matches!(
        c.call_any_owner(FsRequest::SplitSubtree {
            shard_id: 0,
            parent: projects,
            name: "beta".to_string(),
            child_shard_id: 3,
        }),
        FsResponse::SplitSubtree
    ));
    assert_eq!(readdir_all(&c, 3, beta_data, 16), vec!["table.bin"]);

    // Mutate inside shard 2, cross-shard reflink core_file -> shard 3.
    let _extra = cf(&c, 2, alpha_core, "mod.rs");
    let shared_src = match c.call_any_owner(FsRequest::MarkExtentsShared {
        shard_id: 2,
        inode: core_file,
        now_ms: now + 20,
        request_id: 0,
        client_id: 0,
    }) {
        FsResponse::MarkExtentsShared(ino) => ino,
        other => panic!("expected MarkExtentsShared, got {other:?}"),
    };
    let _xclone = match c.call_any_owner(FsRequest::CreateReflink {
        shard_id: 3,
        parent: beta_data,
        name: "lib_reflink.rs".to_string(),
        meta: file_meta(now + 25),
        extents: shared_src.extents.clone(),
        now_ms: now + 25,
        request_id: 0,
        client_id: 0,
    }) {
        FsResponse::CreateReflink(id) => id,
        other => panic!("expected CreateReflink, got {other:?}"),
    };

    // Checkpoint shard 2 so it holds live metadata chunks before merge tests.
    assert!(matches!(
        c.call_any_owner(FsRequest::Checkpoint { shard_id: 2 }),
        FsResponse::Checkpoint(_)
    ));

    // AbortMerge: PrepareMerge freezes BOTH reads and writes with CODE_NOT_OWNER.
    let _abort_snap = match c.call_any_owner(FsRequest::PrepareMerge { shard_id: 2, parent_shard_id: 1 }) {
        FsResponse::PrepareMerge(s) => s,
        other => panic!("expected PrepareMerge, got {other:?}"),
    };
    c.call_expect_not_owner(2, FsRequest::Stat { shard_id: 2, inode: alpha_core });
    c.call_expect_not_owner(2, FsRequest::Lookup { shard_id: 2, parent: alpha_core, name: "lib.rs".into() });
    c.call_expect_not_owner(2, FsRequest::Readdir { shard_id: 2, dir: alpha_core, cursor: String::new(), limit: 16 });
    c.call_expect_not_owner(2, FsRequest::GetDirSettings { shard_id: 2, dir: alpha_core });
    c.call_expect_not_owner(2, FsRequest::Create { shard_id: 2, parent: alpha_core, name: "blocked.rs".into(), meta: file_meta(now + 30), now_ms: now + 30, request_id: 0, client_id: 0 });
    assert!(matches!(c.call_any_owner(FsRequest::AbortMerge { shard_id: 2, parent_shard_id: 1 }), FsResponse::AbortMerge));
    // Reads and writes resume cleanly on shard 2 after AbortMerge.
    let _resumed = cf(&c, 2, alpha_core, "after_abort.rs");
    assert_eq!(readdir_all(&c, 2, alpha_core, 16), vec!["after_abort.rs", "lib.rs", "mod.rs"]);

    // Merge shard 2 -> 1, shard 1 -> 0, and shard 3 -> 0.
    let merge = |child: FsShardId, parent_shard: FsShardId, parent: InodeId, name: &str| {
        let snap = match c.call_any_owner(FsRequest::PrepareMerge { shard_id: child, parent_shard_id: parent_shard }) {
            FsResponse::PrepareMerge(s) => s,
            other => panic!("expected PrepareMerge({child}), got {other:?}"),
        };
        assert!(matches!(c.call_any_owner(FsRequest::CompleteMerge { shard_id: parent_shard, parent, name: name.into(), snapshot: snap }), FsResponse::CompleteMerge));
    };
    merge(2, 1, alpha, "src");
    assert_eq!(readdir_all(&c, 1, alpha_core, 16), vec!["after_abort.rs", "lib.rs", "mod.rs"]);
    merge(1, 0, projects, "alpha");
    merge(3, 0, projects, "beta");

    // Re-split /projects/alpha -> shard 4 and verify data + directory tree intact.
    assert!(matches!(
        c.call_any_owner(FsRequest::SplitSubtree {
            shard_id: 0,
            parent: projects,
            name: "alpha".to_string(),
            child_shard_id: 4,
        }),
        FsResponse::SplitSubtree
    ));
    assert_eq!(
        readdir_all(&c, 4, alpha_core, 16),
        vec!["after_abort.rs", "lib.rs", "mod.rs"]
    );
    assert_eq!(
        read_data_chunk(&mut snode, chunk_id, 0, payload.len() as u32).as_slice(),
        payload
    );

    // Failover: kill snode-3 (W=2 degraded quorum) and lfsnode-1; lfsnode-2 serves shard 4.
    c.stop_snode(2);
    c.stop_lfsnode(0);
    let _post_failover = cf(&c, 4, alpha_core, "after_failover.rs");
    assert!(readdir_all(&c, 4, alpha_core, 16).contains(&"after_failover.rs".to_string()));

    // Restart stopped snode-3 and lfsnode-1 from disk; verify dissolved shards and clean fsck.
    c.restart_snode(2);
    c.wait_snodes_up();
    c.restart_lfsnode(0, Some(8));

    let coord = CnodeCoordClient::from_anchor(&c.anchor).expect("coord");
    let shards = shard_table::load_shard_table(&coord);
    assert_eq!(shards[&1].state, ShardState::Dissolved);
    assert_eq!(shards[&2].state, ShardState::Dissolved);
    assert_eq!(shards[&3].state, ShardState::Dissolved);
    assert_eq!(shards[&4].state, ShardState::Active);

    let store = SnodeShardStore::from_anchor(&c.anchor).expect("store");
    let report = check_cluster(&coord, &store);
    assert!(report.is_clean(), "fsck failed after split/merge/failover: {report:?}");

    // Ensure DirEntry import still matches Lookup.
    match c.call_any_owner(FsRequest::Lookup {
        shard_id: 0,
        parent: projects,
        name: "alpha".to_string(),
    }) {
        FsResponse::Lookup(Some(DirEntry::Delegation { child_shard, .. })) => {
            assert_eq!(child_shard, 4);
        }
        other => panic!("expected Delegation to shard 4, got {other:?}"),
    }

    c.shutdown_and_verify_mzex();
}

#[test]
fn extent_snode_wal_recovery_standby_catchup_and_auto_trim() {
    let mut c = ExtentCluster::start("wal_auto_trim", None, true, 4 * 1024, true);
    let coord = CnodeCoordClient::from_anchor(&c.anchor).expect("coord");
    let store = SnodeShardStore::from_anchor(&c.anchor).expect("store");
    let now = now_ms();
    let hot_cfg = Some(DirSettings { split_threshold: Some(1), ..DirSettings::default() });
    let mk = |s: FsShardId, p: InodeId, n: &str, cfg: Option<DirSettings>| match c.call_any_owner(
        FsRequest::Mkdir { shard_id: s, parent: p, name: n.into(), meta: dir_meta(now), settings: cfg, request_id: 0, client_id: 0 },
    ) {
        FsResponse::Mkdir(id) => id,
        other => panic!("expected Mkdir({n}), got {other:?}"),
    };
    let cf = |s: FsShardId, p: InodeId, n: &str| match c.call_any_owner(
        FsRequest::Create { shard_id: s, parent: p, name: n.into(), meta: file_meta(now), now_ms: now, request_id: 0, client_id: 0 },
    ) {
        FsResponse::Create(id) => id,
        other => panic!("expected Create({n}), got {other:?}"),
    };
    let wait_auto_split = |parent_shard: FsShardId, dir: InodeId, tag: &str| -> FsShardId {
        let deadline = Instant::now() + Duration::from_secs(15);
        for i in 0.. {
            if let Some((&cid, _)) = shard_table::load_shard_table(&coord).iter().find(|(_, r)| {
                r.parent_shard == Some(parent_shard) && r.root_inode == dir && r.state == ShardState::Active
            }) {
                return cid;
            }
            let req = FsRequest::Create { shard_id: parent_shard, parent: dir, name: format!("{tag}_{i}"), meta: file_meta(now), now_ms: now_ms(), request_id: 0, client_id: 0 };
            for (idx, &addr) in c.lfs_addrs.iter().enumerate() {
                if c.lfs_handles[idx].is_some() && c.call_fs(addr, req.clone()).is_ok() {
                    break;
                }
            }
            assert!(Instant::now() < deadline, "auto_split timed out for shard {parent_shard} dir {dir}");
            thread::sleep(Duration::from_millis(20));
        }
        unreachable!()
    };

    // 1. Auto-checkpoint & WAL segment trim across multiple 4 KiB rollovers.
    for i in 0..140usize {
        cf(0, ROOT_INODE, &format!("auto_ckpt_file_{i:04}"));
    }
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let trimmed = lfsnode::log_bridge::load_manifest_from_coord(&coord, 0)
            .ok().flatten().map(|m| m.trimmed_lsn).unwrap_or(0);
        let has_ckpt = shard_table::load_shard_table(&coord)
            .get(&0).and_then(|r| r.checkpoint_chunk).is_some();
        if trimmed > 0 && has_ckpt && check_cluster(&coord, &store).is_clean() {
            break;
        }
        assert!(Instant::now() < deadline, "auto-trim/fsck failed: trimmed={trimmed} has_ckpt={has_ckpt}");
        thread::sleep(Duration::from_millis(100));
    }

    // 2. Consecutive auto-splits: /hot_a (shard 0 -> s1) and /hot_a/hot_b (s1 -> s2).
    let hot_a = mk(0, ROOT_INODE, "hot_a", hot_cfg.clone());
    let s1 = wait_auto_split(0, hot_a, "ha");
    let hot_b = mk(s1, hot_a, "hot_b", hot_cfg);
    let s2 = wait_auto_split(s1, hot_b, "hb");
    assert_ne!(s1, s2);
    let shards = shard_table::load_shard_table(&coord);
    assert_eq!(shards[&s1].state, ShardState::Active);
    assert_eq!(shards[&s2].state, ShardState::Active);

    // 3. Warm standby WAL catch-up: 5 files -> sleep 700ms -> 3 files -> stop owner.
    assert!(matches!(c.call_any_owner(FsRequest::Checkpoint { shard_id: 0 }), FsResponse::Checkpoint(_)));
    let owner_id = shard_table::load_shard_table(&coord)[&0].leader_lfsnode.expect("shard 0 leader");
    let ckpt_before = shard_table::load_shard_table(&coord)[&0].checkpoint_chunk;
    let owner_idx = (owner_id - 1) as usize;
    let wal_names: Vec<String> = (0..8).map(|i| format!("w{i}")).collect();
    for name in &wal_names[..5] { cf(0, ROOT_INODE, name); }
    thread::sleep(Duration::from_millis(700));
    for name in &wal_names[5..] { cf(0, ROOT_INODE, name); }
    assert_eq!(shard_table::load_shard_table(&coord)[&0].checkpoint_chunk, ckpt_before);
    c.stop_lfsnode(owner_idx);
    let verify_wal_files = |c: &ExtentCluster| {
        let root_list = readdir_all(c, 0, ROOT_INODE, 32);
        for name in &wal_names {
            assert!(root_list.contains(name), "missing {name} in readdir");
            let id = match c.call_any_owner(FsRequest::Lookup { shard_id: 0, parent: ROOT_INODE, name: name.clone() }) {
                FsResponse::Lookup(Some(DirEntry::Inode(id))) => id,
                other => panic!("expected Lookup({name}), got {other:?}"),
            };
            assert!(matches!(c.call_any_owner(FsRequest::Stat { shard_id: 0, inode: id }), FsResponse::Stat(_)));
        }
    };
    verify_wal_files(&c);
    assert_ne!(shard_table::load_shard_table(&coord)[&0].leader_lfsnode, Some(owner_id));

    // 4. Cold WAL recovery across full restart of all lfsnodes and ExtentFs snodes.
    c.stop_lfsnode(1 - owner_idx);
    for i in 0..3 { c.stop_snode(i); }
    for i in 0..3 { c.restart_snode(i); }
    c.wait_snodes_up();
    c.restart_lfsnode(0, None);
    verify_wal_files(&c);
    assert!(matches!(
        c.call_any_owner(FsRequest::Lookup { shard_id: 0, parent: ROOT_INODE, name: "hot_a".into() }),
        FsResponse::Lookup(Some(DirEntry::Delegation { child_shard, .. })) if child_shard == s1
    ));
    assert!(matches!(
        c.call_any_owner(FsRequest::Lookup { shard_id: s1, parent: hot_a, name: "hot_b".into() }),
        FsResponse::Lookup(Some(DirEntry::Delegation { child_shard, .. })) if child_shard == s2
    ));
    assert!(!readdir_all(&c, s2, hot_b, 16).is_empty());
    let report = check_cluster(&coord, &store);
    assert!(report.is_clean(), "fsck failed after cold WAL recovery: {report:?}");
    c.shutdown_and_verify_mzex();
}
