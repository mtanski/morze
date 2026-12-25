//! Real-process chaos and end-to-end battle tests for the `morze` distributed filesystem:
//! 1 `CnodeServer` + 3 RAM-backed `snode` processes + `LfsServer` instances.

use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode_server::node::{CnodeConfig, CnodeHandle, CnodeServer};
use cnode::wire::{Anchor, AnchorPeer};
use cnode::CnodeCommand;
use diskio::FlushPolicy;
use lfsnode::model::{AppendCommitMode, CompressionMode, DirSettings, FsProtectionSpec};
use lfsnode::server::{LfsConfig, LfsHandle, LfsServer};
use morze_cnode_client::CnodeClient;
use morze_fs_client::{AppendOpts, FsClient};

static NEXT_CLUSTER_ID: AtomicU64 = AtomicU64::new(1);

struct ChildGuard(Vec<Option<Child>>);

impl ChildGuard {
    fn kill_index(&mut self, idx: usize) {
        if let Some(mut child) = self.0.get_mut(idx).and_then(Option::take) {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        for slot in &mut self.0 {
            if let Some(mut child) = slot.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }
}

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

fn repo_root() -> PathBuf {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    manifest_dir.parent().unwrap().parent().unwrap().to_path_buf()
}

fn snode_release_bin() -> PathBuf {
    if let Ok(p) = std::env::var("MORZE_SNODE_BIN") {
        if !p.is_empty() {
            return PathBuf::from(p);
        }
    }
    let path = repo_root().join("target").join("release").join("snode");
    assert!(
        path.exists(),
        "build snode release binary first: {}",
        path.display()
    );
    path
}

fn morze_ctl_debug_bin() -> PathBuf {
    if let Ok(p) = std::env::var("MORZE_CTL_BIN") {
        if !p.is_empty() {
            return PathBuf::from(p);
        }
    }
    if let Ok(p) = std::env::var("MORZE_MORZE_CTL_BIN") {
        if !p.is_empty() {
            return PathBuf::from(p);
        }
    }
    let path = repo_root().join("target").join("debug").join("morze-ctl");
    if !path.exists() {
        let status = Command::new("cargo")
            .args([
                "build",
                "--manifest-path",
                repo_root()
                    .join("client/morze-ctl/Cargo.toml")
                    .to_str()
                    .unwrap(),
            ])
            .status()
            .expect("build morze-ctl");
        assert!(status.success(), "cargo build morze-ctl failed: {status}");
    }
    path
}

struct TestCluster {
    tmp_dir: PathBuf,
    anchor: Anchor,
    anchor_path: PathBuf,
    cnode_handle: Option<CnodeHandle>,
    cnode_client: CnodeClient,
    snodes: ChildGuard,
    lfs_nodes: Vec<Option<LfsHandle>>,
    fs: FsClient,
}

impl TestCluster {
    fn spawn(num_lfs: usize, lease_ttl_ms: u64) -> Self {
        let snode_bin = snode_release_bin();
        let seq = NEXT_CLUSTER_ID.fetch_add(1, Ordering::Relaxed);
        let tmp_dir = std::env::temp_dir().join(format!(
            "morze_fs_battle_{}_{}_{}",
            std::process::id(),
            seq,
            now_ms()
        ));
        let _ = std::fs::remove_dir_all(&tmp_dir);
        std::fs::create_dir_all(&tmp_dir).unwrap();

        let cnode_port = free_udp_port();
        let anchor = Anchor {
            cluster_uuid: 0xB477_1E00_0000_0000_u128 | (seq as u128),
            peers: vec![AnchorPeer {
                id: 1,
                addr: format!("127.0.0.1:{cnode_port}"),
            }],
            auth_token: None,
        };
        let anchor_path = tmp_dir.join("anchor.json");
        anchor.save(&anchor_path).expect("save anchor.json");

        let cnode_addr: SocketAddr = anchor.peers[0].addr.parse().unwrap();
        let cnode_handle = CnodeServer::spawn(CnodeConfig::new(
            1,
            anchor.clone(),
            tmp_dir.join("cnode-1.redb"),
            cnode_addr,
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
            std::thread::sleep(Duration::from_millis(50));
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
            snodes.0.push(Some(child));
        }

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

        let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
        let rep33 = ProtectionSpec::Replicate { n: 3, w: 3 };
        let policy = PoolPolicy {
            device_class: None,
            failure_domain_level: "rack".to_string(),
            flush_policy: FlushPolicy::Fsync,
            default_protection: rep32.clone(),
            allowed_protections: vec![rep32, rep33],
            max_bytes: None,
            domain_constraints: Vec::new(),
            is_meta: false,
        };
        cnode_client
            .create_pool(1, "fs-pool".to_string(), policy, 64)
            .expect("create pool 1");

        let mut lfs_nodes = Vec::with_capacity(num_lfs);
        for id in 1..=(num_lfs as u64) {
            let addr: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
            let mut cfg = LfsConfig::new(id, anchor.clone(), addr);
            cfg.lease_ttl_ms = lease_ttl_ms;
            let handle = LfsServer::spawn(cfg).expect("spawn lfsnode");
            lfs_nodes.push(Some(handle));
        }

        let mut fs = FsClient::from_anchor(&anchor).expect("fs client");
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(nodes) = fs.discover_nodes() {
                if nodes.len() == num_lfs {
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "not all {num_lfs} lfsnodes registered"
            );
            std::thread::sleep(Duration::from_millis(50));
        }

        Self {
            tmp_dir,
            anchor,
            anchor_path,
            cnode_handle: Some(cnode_handle),
            cnode_client,
            snodes,
            lfs_nodes,
            fs,
        }
    }

    fn stop_lfs(&mut self, idx: usize) {
        if let Some(mut handle) = self.lfs_nodes.get_mut(idx).and_then(Option::take) {
            handle.join();
        }
    }
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        for slot in &mut self.lfs_nodes {
            if let Some(mut handle) = slot.take() {
                handle.join();
            }
        }
        if let Some(mut cnode) = self.cnode_handle.take() {
            cnode.stop();
            let _ = cnode.join();
        }
        let _ = std::fs::remove_dir_all(&self.tmp_dir);
    }
}

#[test]
fn e2e_lfsnode_failover_and_wal_replay() {
    let lease_ttl_ms = 1200;
    let mut c = TestCluster::spawn(2, lease_ttl_ms);

    c.fs.init_root(1).expect("init_root");
    c.fs.mkdir("/data", None).expect("mkdir /data");
    c.fs.set_dir_settings(
        "/data",
        DirSettings {
            pool_id: Some(1),
            default_protection: Some(FsProtectionSpec::default_r3()),
            compression: Some(CompressionMode::Lz4),
            ..Default::default()
        },
    )
    .expect("set_dir_settings /data");

    c.fs.create("/data/log.bin", None)
        .expect("create /data/log.bin");
    let part1 = vec![0xA1u8; 4096];
    let part2 = vec![0xB2u8; 4096];
    let sz1 = c.fs.write_append("/data/log.bin", &part1).expect("append 1");
    assert_eq!(sz1, part1.len() as u64);
    let sz2 = c.fs.write_append("/data/log.bin", &part2).expect("append 2");
    assert_eq!(sz2, (part1.len() + part2.len()) as u64);

    // Stop lfsnode-1 (owner of shard 0) and force lease expiration.
    c.stop_lfs(0);
    std::thread::sleep(Duration::from_millis(lease_ttl_ms + 300));
    let _ = c.cnode_client.propose(&CnodeCommand::ExpireLeases {
        now_ms: now_ms() + lease_ttl_ms,
    });

    // Fresh FsClient or existing FsClient must fail over to lfsnode-2,
    // which replays shard 0's WAL from snode.
    let expected_before = [part1.as_slice(), part2.as_slice()].concat();
    let got_before = c
        .fs
        .read_file("/data/log.bin")
        .expect("read_file after failover");
    assert_eq!(got_before, expected_before);

    let settings = c
        .fs
        .get_dir_settings("/data")
        .expect("get_dir_settings after failover");
    assert_eq!(settings.pool_id, Some(1));
    assert_eq!(settings.compression, CompressionMode::Lz4);

    // Append new data through lfsnode-2.
    let part3 = b"written after lfsnode-2 failover";
    let sz3 = c.fs.write_append("/data/log.bin", part3).expect("append 3");
    assert_eq!(sz3, (expected_before.len() + part3.len()) as u64);

    let expected_after = [expected_before.as_slice(), part3.as_slice()].concat();
    let got_after = c
        .fs
        .read_file("/data/log.bin")
        .expect("read_file after failover append");
    assert_eq!(got_after, expected_after);

    let report = c.fs.fsck().expect("fsck after failover");
    assert!(report.is_clean(), "fsck reported issues: {report:?}");
}

#[test]
fn e2e_snode_quorum_fault_tolerance() {
    let mut c = TestCluster::spawn(2, 10_000);
    c.fs.init_root(1).expect("init_root");
    c.fs.mkdir("/q", None).expect("mkdir /q");
    c.fs.create("/q/before.txt", None).expect("create before");
    let before = b"before losing one snode";
    c.fs.write_append("/q/before.txt", before)
        .expect("write before");

    // Kill 1 of 3 snodes; r=3, w=2 quorum remains intact.
    c.snodes.kill_index(0);

    c.fs.mkdir("/q/sub", None).expect("mkdir /q/sub");
    c.fs.create("/q/sub/after.txt", None).expect("create after");
    let after = b"written while one snode is down";
    c.fs.write_append("/q/sub/after.txt", after)
        .expect("write after");

    assert_eq!(c.fs.read_file("/q/before.txt").unwrap(), before);
    assert_eq!(c.fs.read_file("/q/sub/after.txt").unwrap(), after);

    c.fs.split_dir("/q/sub", 2).expect("split_dir /q/sub");
    assert_eq!(c.fs.read_file("/q/sub/after.txt").unwrap(), after);

    c.fs.merge_shard("/q", "sub", 2)
        .expect("merge_shard /q/sub");
    assert_eq!(c.fs.read_file("/q/sub/after.txt").unwrap(), after);
}

#[test]
fn e2e_large_stream_files_and_multi_shard() {
    let mut c = TestCluster::spawn(2, 10_000);
    c.fs.init_root(1).expect("init_root");
    c.fs.mkdir("/s1", None).expect("mkdir /s1");
    c.fs.mkdir("/s2", None).expect("mkdir /s2");

    // 128 KiB (>64 KiB frame size) exercising shinkansen streaming.
    let big1: Vec<u8> = (0..(128 * 1024)).map(|i| (i % 251) as u8).collect();
    let big2: Vec<u8> = (0..(128 * 1024)).map(|i| ((i * 7 + 13) % 251) as u8).collect();

    c.fs.create("/s1/big.bin", None).expect("create /s1/big.bin");
    c.fs.write_append("/s1/big.bin", &big1)
        .expect("write /s1/big.bin");
    assert_eq!(c.fs.read_file("/s1/big.bin").unwrap(), big1);

    c.fs.create("/s2/big.bin", None).expect("create /s2/big.bin");
    c.fs.write_append("/s2/big.bin", &big2)
        .expect("write /s2/big.bin");
    assert_eq!(c.fs.read_file("/s2/big.bin").unwrap(), big2);

    c.fs.split_dir("/s1", 1).expect("split_dir /s1 -> 1");
    c.fs.split_dir("/s2", 2).expect("split_dir /s2 -> 2");

    let shards = c.fs.list_shards().expect("list_shards");
    assert!(shards.iter().any(|s| s.shard_id == 1));
    assert!(shards.iter().any(|s| s.shard_id == 2));

    assert_eq!(c.fs.read_file("/s1/big.bin").unwrap(), big1);
    assert_eq!(c.fs.read_file("/s2/big.bin").unwrap(), big2);

    c.fs.create("/s1/extra.txt", None)
        .expect("create /s1/extra.txt");
    c.fs.write_append("/s1/extra.txt", b"s1-extra")
        .expect("write /s1/extra.txt");
    c.fs.create("/s2/extra.txt", None)
        .expect("create /s2/extra.txt");
    c.fs.write_append("/s2/extra.txt", b"s2-extra")
        .expect("write /s2/extra.txt");

    c.fs.merge_shard("/", "s1", 1).expect("merge_shard s1");
    c.fs.merge_shard("/", "s2", 2).expect("merge_shard s2");

    assert_eq!(c.fs.read_file("/s1/big.bin").unwrap(), big1);
    assert_eq!(c.fs.read_file("/s2/big.bin").unwrap(), big2);
    assert_eq!(c.fs.read_file("/s1/extra.txt").unwrap(), b"s1-extra");
    assert_eq!(c.fs.read_file("/s2/extra.txt").unwrap(), b"s2-extra");

    let report = c.fs.fsck().expect("fsck");
    assert!(report.is_clean(), "fsck reported issues: {report:?}");
}

#[test]
fn e2e_morze_ctl_fs_cli_smoke() {
    let ctl = morze_ctl_debug_bin();
    let c = TestCluster::spawn(2, 10_000);
    let anchor_str = c.anchor_path.to_str().unwrap();

    let run = |args: &[&str]| -> String {
        let out = Command::new(&ctl)
            .args(["--anchor", anchor_str])
            .args(args)
            .output()
            .expect("run morze-ctl");
        assert!(
            out.status.success(),
            "morze-ctl {args:?} failed ({}):\nstdout: {}\nstderr: {}",
            out.status,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).to_string()
    };

    run(&["fs", "init", "--meta-pool", "1"]);
    run(&["fs", "mkdir", "/cli"]);
    run(&[
        "fs",
        "settings",
        "/cli",
        "--pool",
        "1",
        "--rep",
        "3/2",
        "--compression",
        "lz4",
    ]);
    let settings_json = run(&["--json", "fs", "settings", "/cli"]);
    assert!(
        settings_json.contains("\"pool_id\": 1") || settings_json.contains("\"pool_id\":1"),
        "unexpected settings json: {settings_json}"
    );

    run(&["fs", "put", "/cli/hello.txt", "--data", "hello-from-cli"]);
    let cat_out = run(&["fs", "cat", "/cli/hello.txt"]);
    assert_eq!(cat_out.trim(), "hello-from-cli");

    let ls_out = run(&["fs", "ls", "/cli"]);
    assert!(ls_out.contains("hello.txt"), "unexpected ls: {ls_out}");

    let stat_json = run(&["--json", "fs", "stat", "/cli/hello.txt"]);
    assert!(
        stat_json.contains("hello.txt") || stat_json.contains("14"),
        "unexpected stat json: {stat_json}"
    );

    let shards_json = run(&["--json", "fs", "shards"]);
    assert!(
        shards_json.contains("\"shard_id\""),
        "unexpected shards json: {shards_json}"
    );

    run(&["fs", "check"]);
    run(&["fs", "rm", "/cli/hello.txt"]);
    run(&["fs", "rmdir", "/cli"]);
    let _ = c.anchor.cluster_uuid;
}

#[test]
fn e2e_fast_append_handle_policies() {
    let mut c = TestCluster::spawn(2, 10_000);
    c.fs.init_root(1).expect("init_root");
    c.fs.mkdir("/fast", None).expect("mkdir /fast");

    // 1. W=2 + OnSealOrRollover: many small appends, flush_meta, close, fsck clean.
    c.fs.create("/fast/batch.log", None)
        .expect("create batch.log");
    let mut h_batch = c
        .fs
        .open_append(
            "/fast/batch.log",
            AppendOpts {
                protection: Some(ProtectionSpec::Replicate { n: 3, w: 2 }),
                commit_mode: Some(AppendCommitMode::OnSealOrRollover),
                max_chunk_bytes: Some(64 * 1024),
            },
        )
        .expect("open_append batch.log");

    let mut expected_batch = Vec::new();
    for i in 0..25u32 {
        let rec = format!("rec-{i:03};");
        let off = h_batch.append(&mut c.fs, rec.as_bytes()).expect("batch append");
        expected_batch.extend_from_slice(rec.as_bytes());
        assert_eq!(off, expected_batch.len() as u64);
    }
    // Before flush_meta, lfsnode size is still 0 in OnSealOrRollover mode.
    assert_eq!(c.fs.stat("/fast/batch.log").unwrap().meta.size, 0);
    let flushed = h_batch.flush_meta(&mut c.fs).expect("flush_meta");
    assert_eq!(flushed, expected_batch.len() as u64);
    assert_eq!(
        c.fs.read_file("/fast/batch.log").expect("read batch after flush"),
        expected_batch
    );
    let closed = h_batch.close(&mut c.fs).expect("close batch.log");
    assert_eq!(closed, expected_batch.len() as u64);
    assert_eq!(
        c.fs.read_file("/fast/batch.log").expect("read batch after close"),
        expected_batch
    );

    // 2. W=3 + PerFlush: every append is immediately visible to read_file.
    c.fs.create("/fast/sync.log", None)
        .expect("create sync.log");
    let mut h_sync = c
        .fs
        .open_append(
            "/fast/sync.log",
            AppendOpts {
                protection: Some(ProtectionSpec::Replicate { n: 3, w: 3 }),
                commit_mode: Some(AppendCommitMode::PerFlush),
                max_chunk_bytes: Some(64 * 1024),
            },
        )
        .expect("open_append sync.log");
    let mut expected_sync = Vec::new();
    for i in 0..5u32 {
        let rec = format!("sync-{i}|");
        let off = h_sync.append(&mut c.fs, rec.as_bytes()).expect("sync append");
        expected_sync.extend_from_slice(rec.as_bytes());
        assert_eq!(off, expected_sync.len() as u64);
        assert_eq!(
            c.fs.read_file("/fast/sync.log").expect("read sync immediately"),
            expected_sync
        );
    }
    h_sync.close(&mut c.fs).expect("close sync.log");

    // 3. Automatic chunk rollover (max_chunk_bytes = 256).
    c.fs.create("/fast/roll.log", None)
        .expect("create roll.log");
    let mut h_roll = c
        .fs
        .open_append(
            "/fast/roll.log",
            AppendOpts {
                protection: Some(ProtectionSpec::Replicate { n: 3, w: 2 }),
                commit_mode: Some(AppendCommitMode::OnSealOrRollover),
                max_chunk_bytes: Some(256),
            },
        )
        .expect("open_append roll.log");
    let mut expected_roll = Vec::new();
    for i in 0..10u8 {
        let block = vec![b'A' + i; 100];
        h_roll.append(&mut c.fs, &block).expect("roll append");
        expected_roll.extend_from_slice(&block);
    }
    h_roll.close(&mut c.fs).expect("close roll.log");
    let roll_stat = c.fs.stat("/fast/roll.log").expect("stat roll.log");
    assert!(
        roll_stat.extents.len() >= 4,
        "expected rollover across >=4 extents, got {}",
        roll_stat.extents.len()
    );
    assert_eq!(
        c.fs.read_file("/fast/roll.log").expect("read roll.log"),
        expected_roll
    );

    // 4. Crash-reconcile: simulate writer crashing after direct snode append without flush_meta.
    c.fs.create("/fast/crash.log", None)
        .expect("create crash.log");
    let mut h_crash = c
        .fs
        .open_append(
            "/fast/crash.log",
            AppendOpts {
                protection: Some(ProtectionSpec::Replicate { n: 3, w: 2 }),
                commit_mode: Some(AppendCommitMode::OnSealOrRollover),
                max_chunk_bytes: Some(64 * 1024),
            },
        )
        .expect("open_append crash.log");
    let first = b"committed-part|";
    h_crash.append(&mut c.fs, first).expect("append first");
    h_crash.flush_meta(&mut c.fs).expect("flush first");
    let pool_id = h_crash.pool_id;
    let chunk_id = h_crash.chunk_id;
    let prot = h_crash.protection.clone();
    let offset = h_crash.chunk_offset;
    drop(h_crash);

    let orphan = b"unflushed-tail-bytes";
    let new_len = c
        .fs
        .snode_mut()
        .append_replicated(pool_id, chunk_id, offset, orphan, &prot)
        .expect("direct snode append simulating crash");
    assert_eq!(new_len, (first.len() + orphan.len()) as u64);
    assert_eq!(
        c.fs.stat("/fast/crash.log").unwrap().meta.size,
        first.len() as u64
    );

    let recovered = c
        .fs
        .reconcile_open_tail("/fast/crash.log")
        .expect("reconcile_open_tail");
    let expected_crash = [first.as_slice(), orphan.as_slice()].concat();
    assert_eq!(recovered, expected_crash.len() as u64);
    assert_eq!(
        c.fs.read_file("/fast/crash.log").expect("read crash.log"),
        expected_crash
    );

    let report = c.fs.fsck().expect("fsck after fast append tests");
    assert!(report.is_clean(), "fsck reported issues: {report:?}");
}

#[test]
fn e2e_multi_lfsnode_active_active_shards() {
    let lease_ttl_ms = 1200;
    let mut c = TestCluster::spawn(2, lease_ttl_ms);

    c.fs.init_root(1).expect("init_root");
    c.fs.mkdir("/cold", None).expect("mkdir /cold");
    c.fs.mkdir("/hot", None).expect("mkdir /hot");
    c.fs.create("/cold/base.txt", None)
        .expect("create /cold/base.txt");
    c.fs.write_append("/cold/base.txt", b"cold-0")
        .expect("write /cold/base.txt");
    c.fs.create("/hot/seed.txt", None)
        .expect("create /hot/seed.txt");
    c.fs.write_append("/hot/seed.txt", b"hot-seed")
        .expect("write /hot/seed.txt");

    // Determine which lfsnode owns shard 0.
    let shards = c.fs.list_shards().expect("list_shards");
    let owner0 = shards
        .iter()
        .find(|s| s.shard_id == 0)
        .and_then(|s| s.leader_lfsnode)
        .expect("shard 0 should have an owner");
    let owner1 = if owner0 == 1 { 2 } else { 1 };

    // Split /hot into shard 1 and pin shard 1's lease to the other lfsnode.
    c.fs.split_dir("/hot", 1).expect("split_dir /hot -> 1");
    let now = now_ms();
    c.cnode_client
        .propose(&CnodeCommand::AcquireLease {
            key: lfsnode::lease_key(1),
            owner: owner1,
            lease_until_ms: now + lease_ttl_ms,
            now_ms: now,
        })
        .expect("pin shard 1 lease to other lfsnode");

    // First op on /hot routes to owner1 via the cnode lease owner.
    c.fs.create("/hot/a.txt", None).expect("create /hot/a.txt");
    c.fs.write_append("/hot/a.txt", b"hot-a")
        .expect("write /hot/a.txt");

    // Confirm active-active ownership across both lfsnodes.
    let shards = c.fs.list_shards().expect("list_shards after split");
    let s0_owner = shards
        .iter()
        .find(|s| s.shard_id == 0)
        .and_then(|s| s.leader_lfsnode);
    let s1_owner = shards
        .iter()
        .find(|s| s.shard_id == 1)
        .and_then(|s| s.leader_lfsnode);
    assert_eq!(s0_owner, Some(owner0));
    assert_eq!(s1_owner, Some(owner1));
    assert_ne!(s0_owner, s1_owner);

    // Interleaved reads & writes across both active shards.
    for i in 0..5u32 {
        let cold_path = format!("/cold/c{i}.txt");
        let cold_data = format!("cold-payload-{i}");
        c.fs.create(&cold_path, None).expect("create cold file");
        c.fs.write_append(&cold_path, cold_data.as_bytes())
            .expect("write cold file");

        let hot_path = format!("/hot/h{i}.txt");
        let hot_data = format!("hot-payload-{i}");
        c.fs.create(&hot_path, None).expect("create hot file");
        c.fs.write_append(&hot_path, hot_data.as_bytes())
            .expect("write hot file");

        assert_eq!(c.fs.read_file(&cold_path).unwrap(), cold_data.as_bytes());
        assert_eq!(c.fs.read_file(&hot_path).unwrap(), hot_data.as_bytes());
    }

    // Kill the lfsnode owning shard 1 and let shard 1's lease expire.
    let kill_idx = (owner1 - 1) as usize;
    c.stop_lfs(kill_idx);
    std::thread::sleep(Duration::from_millis(lease_ttl_ms + 300));
    let _ = c.cnode_client.propose(&CnodeCommand::ExpireLeases {
        now_ms: now_ms() + lease_ttl_ms,
    });

    // Shard 1 must fail over to owner0 with full morze-log WAL replay.
    assert_eq!(c.fs.read_file("/hot/seed.txt").unwrap(), b"hot-seed");
    assert_eq!(c.fs.read_file("/hot/a.txt").unwrap(), b"hot-a");
    for i in 0..5u32 {
        let hot_path = format!("/hot/h{i}.txt");
        assert_eq!(
            c.fs.read_file(&hot_path).unwrap(),
            format!("hot-payload-{i}").as_bytes()
        );
        let cold_path = format!("/cold/c{i}.txt");
        assert_eq!(
            c.fs.read_file(&cold_path).unwrap(),
            format!("cold-payload-{i}").as_bytes()
        );
    }

    // New writes to shard 1 continue on owner0 after failover.
    c.fs.create("/hot/after_failover.txt", None)
        .expect("create /hot/after_failover.txt");
    c.fs.write_append("/hot/after_failover.txt", b"recovered-by-owner0")
        .expect("write /hot/after_failover.txt");
    assert_eq!(
        c.fs.read_file("/hot/after_failover.txt").unwrap(),
        b"recovered-by-owner0"
    );

    let shards_after = c.fs.list_shards().expect("list_shards after failover");
    assert_eq!(
        shards_after
            .iter()
            .find(|s| s.shard_id == 1)
            .and_then(|s| s.leader_lfsnode),
        Some(owner0)
    );

    let report = c.fs.fsck().expect("fsck after active-active failover");
    assert!(report.is_clean(), "fsck reported issues: {report:?}");
}
