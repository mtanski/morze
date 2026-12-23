//! Multi-lane `lfsnode` chaos, forwarding, hot-cache, and heat-tracker tests.

use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode::wire::{Anchor, AnchorPeer};
use lfsnode::lsm_shard::ReplyTarget;
use lfsnode::model::{DirEntry, FileExtent, FsError, FsProtectionSpec, Inode, InodeMeta};
use lfsnode::shard::ShardEngine;
use lfsnode::shard_table;
use lfsnode::wire::{
    FsRequest, FsResponse, LfsNodeInfo, LfsStatus, OP_LFS_STATUS,
};
use lfsnode::{
    select_child_shard_for_least_loaded_lane, CnodeCoordClient, HeatTracker, HotCache, LfsConfig,
    LfsServer, LsmShard,
};
use morze_cnode_client::CnodeClient;
use shinkansen::bearer::BatchIoUring;
use shinkansen::client::session::SubmitError;
use shinkansen::client::Session;
use shinkansen::rpc::dispatch::{Event, Reply};
use shinkansen::transport::Budget;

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

const TEST_AUTH_TOKEN: &str = "test-lfs-chaos-token";

fn bin_path(name: &str) -> PathBuf {
    let env_key = match name {
        "cnode" => Some("MORZE_CNODE_BIN"),
        "snode" => Some("MORZE_SNODE_BIN"),
        "snode-fsck" => Some("MORZE_SNODE_FSCK_BIN"),
        "lfsnode" => Some("MORZE_LFSNODE_BIN"),
        _ => None,
    };
    if let Some(key) = env_key {
        if let Some(val) = std::env::var_os(key) {
            let p = PathBuf::from(val);
            if p.exists() {
                return p;
            }
        }
    }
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

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn call_lfs(
    addr: SocketAddr,
    op: u8,
    payload: &[u8],
    timeout_ms: u64,
) -> Result<Vec<u8>, String> {
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65_507)
        .map_err(|e| format!("bind failed: {e}"))?;
    let mut session = Session::client(bearer, Budget::new(16, 4096), addr);
    session.set_auth_token(Some(TEST_AUTH_TOKEN.as_bytes().to_vec()));
    let deadline = now_ms().saturating_add(timeout_ms);
    let mut req_id = None;
    let mut spins = 0u32;
    loop {
        let now = now_ms();
        if req_id.is_none() {
            match session.submit_small(op, 0, 0, payload, timeout_ms, now, false) {
                Ok(id) => req_id = Some(id),
                Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => {}
                Err(e) => return Err(format!("submit error: {e:?}")),
            }
        }
        for ev in session.poll(now) {
            match ev {
                Event::Completed { request_id, reply } if Some(request_id) == req_id => {
                    return match reply {
                        Reply::Ok { body } => Ok(body.to_vec()),
                        Reply::Err { code, message } => {
                            Err(format!("rpc error {code:#x}: {message}"))
                        }
                        other => Err(format!("unexpected reply: {other:?}")),
                    };
                }
                Event::TimedOut { request_id, .. } if Some(request_id) == req_id => {
                    return Err("timeout".to_string());
                }
                Event::HandshakeFailed { reason } => {
                    return Err(format!("handshake failed: {reason:?}"));
                }
                _ => {}
            }
        }
        if now >= deadline {
            return Err("deadline exceeded".to_string());
        }
        if spins < 64 {
            spins += 1;
            std::hint::spin_loop();
        } else {
            thread::sleep(Duration::from_micros(50));
        }
    }
}

fn call_fs(addr: SocketAddr, req: FsRequest) -> Result<FsResponse, String> {
    let op = req.op();
    let payload = req.to_capnp();
    let body = call_lfs(addr, op, &payload, 5_000)?;
    FsResponse::from_capnp(op, &body)
}

#[test]
fn lfs_node_info_lane_addrs_serde() {
    let info = LfsNodeInfo {
        node_id: 7,
        addr: "127.0.0.1:9000".to_string(),
        lane_addrs: vec![
            "127.0.0.1:9000".to_string(),
            "127.0.0.1:9001".to_string(),
            "127.0.0.1:9002".to_string(),
            "127.0.0.1:9003".to_string(),
        ],
    };
    let json = serde_json::to_vec(&info).expect("serialize");
    let decoded: LfsNodeInfo = serde_json::from_slice(&json).expect("deserialize");
    assert_eq!(decoded, info);

    // Backwards compatibility: missing lane_addrs defaults to empty vec.
    let legacy = br#"{"node_id":3,"addr":"127.0.0.1:8000"}"#;
    let decoded_legacy: LfsNodeInfo = serde_json::from_slice(legacy).expect("legacy");
    assert_eq!(decoded_legacy.node_id, 3);
    assert_eq!(decoded_legacy.addr, "127.0.0.1:8000");
    assert!(decoded_legacy.lane_addrs.is_empty());
}

#[test]
fn heat_tracker_threshold_cooldown_and_hysteresis() {
    let mut tracker = HeatTracker::new(16);
    let t0 = 1_000u64;

    // 100 ops is far below 5k ops/s threshold.
    for _ in 0..100 {
        tracker.record_op(10, t0);
    }
    assert!(tracker.should_split(10, None, t0).is_none());

    // Explicit DirSettings.split_threshold can trigger lower.
    assert!(tracker.should_split(10, Some(50), t0).is_some());

    // Push directory 10 past 5k ops/s and >25% shard heat.
    for _ in 0..8_000 {
        tracker.record_op(10, t0);
    }
    let candidate = tracker
        .maybe_emit_split(0, 10, None, 1, 4, &[100, 50, 10, 80], t0)
        .expect("should emit split candidate");
    assert_eq!(candidate.target_lane, 2);
    assert_eq!(candidate.target_child_shard % 4, 2);
    assert_eq!(candidate.target_child_shard, 2);

    // Max 1 split in flight.
    tracker.mark_split_started(t0);
    assert!(tracker.should_split(10, None, t0).is_none());
    tracker.mark_split_finished();

    // 60s cooldown blocks immediate re-split.
    assert!(tracker.should_split(10, None, t0 + 10_000).is_none());
    assert!(tracker.should_split(10, None, t0 + 59_999).is_none());

    // After 60s cooldown and decay, shard is cool enough to merge (4:1 hysteresis).
    assert!(tracker.should_merge(None, t0 + 60_001));
}

#[test]
fn select_child_shard_hits_least_loaded_lane() {
    let loads = [500, 200, 900, 50];
    let (lane, shard) = select_child_shard_for_least_loaded_lane(10, 4, &loads);
    assert_eq!(lane, 3);
    assert_eq!(shard % 4, 3);
    assert!(shard >= 10);
    assert_eq!(shard, 11);

    let (lane2, shard2) = select_child_shard_for_least_loaded_lane(4, 4, &[10, 20, 30, 40]);
    assert_eq!(lane2, 0);
    assert_eq!(shard2, 4);
}

#[test]
fn hot_cache_bounded_eviction() {
    let mut cache = HotCache::new(2, 2);
    for id in 1..=3u64 {
        cache.put_inode(Inode::new_dir(id, None, InodeMeta::new(0, 0, 0o755, 0), None));
        cache.put_dirent(1, format!("f{id}"), DirEntry::Inode(id));
    }
    assert_eq!(cache.inode_len(), 2);
    assert_eq!(cache.dirent_len(), 2);
    assert!(cache.get_inode(1).is_none());
    assert!(cache.get_inode(2).is_some());
    assert!(cache.get_inode(3).is_some());
    assert!(cache.get_dirent(1, "f1").is_none());
    assert!(cache.get_dirent(1, "f3").is_some());
}

#[test]
fn hot_cache_delete_reinsert_ignores_stale_fifo_entry() {
    let mut cache = HotCache::new(2, 2);
    let make_dir = |id| Inode::new_dir(id, None, InodeMeta::new(0, 0, 0o755, 0), None);

    // Inodes: insert 1, 2; remove 1 and re-insert 1 so 2 is now older than 1.
    cache.put_inode(make_dir(1));
    cache.put_inode(make_dir(2));
    cache.remove_inode(1);
    cache.put_inode(make_dir(1));
    cache.put_inode(make_dir(3));
    assert_eq!(cache.inode_len(), 2);
    assert!(cache.get_inode(1).is_some(), "re-inserted inode 1 must not be evicted");
    assert!(cache.get_inode(2).is_none(), "older inode 2 must be evicted");
    assert!(cache.get_inode(3).is_some());

    // Dirents: insert a, b; remove a and re-insert a so b is now older than a.
    cache.put_dirent(1, "a".to_string(), DirEntry::Inode(10));
    cache.put_dirent(1, "b".to_string(), DirEntry::Inode(20));
    cache.remove_dirent(1, "a");
    cache.put_dirent(1, "a".to_string(), DirEntry::Inode(11));
    cache.put_dirent(1, "c".to_string(), DirEntry::Inode(30));
    assert_eq!(cache.dirent_len(), 2);
    assert_eq!(cache.get_dirent(1, "a"), Some(&DirEntry::Inode(11)));
    assert_eq!(cache.get_dirent(1, "b"), None);
    assert_eq!(cache.get_dirent(1, "c"), Some(&DirEntry::Inode(30)));
}

fn empty_test_shard() -> LsmShard {
    let mut inodes = std::collections::BTreeMap::new();
    inodes.insert(
        1,
        Inode::new_dir(1, None, InodeMeta::new(0, 0, 0o755, 0), None),
    );
    let engine = ShardEngine {
        shard_id: 0,
        root_inode: 1,
        meta_pool_id: 1,
        leader_lfsnode: 1,
        lease_epoch: 1,
        log_writer: None,
        applied_lsn: 0,
        next_inode: 2,
        inode_hi: 1000,
        inodes,
        dir_entries: std::collections::BTreeMap::new(),
    };
    LsmShard::new(engine)
}

fn dummy_target(request_id: u64) -> ReplyTarget {
    ReplyTarget {
        from_lane: None,
        peer_key: 1,
        request_id,
        shard_id: 0,
        client_req_id: 0,
    }
}

#[test]
fn lsm_shard_same_batch_append_and_seal_overlay() {
    let mut shard = empty_test_shard();
    shard
        .enqueue_mutation(
            FsRequest::Create {
                shard_id: 0,
                parent: 1,
                name: "log.bin".to_string(),
                meta: InodeMeta::new(0, 0, 0o644, 100),
                now_ms: 100,
                request_id: 0,
            client_id: 0,
            },
            dummy_target(1),
            100,
        )
        .expect("enqueue create");
    let file_ino = 2u64;

    shard
        .enqueue_mutation(
            FsRequest::CommitRollingAppend {
                shard_id: 0,
                inode: file_ino,
                extent: FileExtent {
                    file_offset: 0,
                    len: 10,
                    pool_id: 1,
                    chunk_id: 42,
                    chunk_offset: 0,
                    protection: FsProtectionSpec::default_r3(),
                    sealed: false,
                    shared: false,
                },
                mtime_ms: 101,
                request_id: 0,
            client_id: 0,
            },
            dummy_target(2),
            101,
        )
        .expect("enqueue rolling append");

    shard
        .enqueue_mutation(
            FsRequest::CommitTailAppend {
                shard_id: 0,
                inode: file_ino,
                new_size: 25,
                mtime_ms: 102,
                request_id: 0,
            client_id: 0,
            },
            dummy_target(3),
            102,
        )
        .expect("enqueue first tail append");

    shard
        .enqueue_mutation(
            FsRequest::CommitTailAppend {
                shard_id: 0,
                inode: file_ino,
                new_size: 40,
                mtime_ms: 103,
                request_id: 0,
            client_id: 0,
            },
            dummy_target(4),
            103,
        )
        .expect("enqueue second tail append");

    shard
        .enqueue_mutation(
            FsRequest::SealFile {
                shard_id: 0,
                inode: file_ino,
                mtime_ms: 104,
                request_id: 0,
            client_id: 0,
            },
            dummy_target(5),
            104,
        )
        .expect("enqueue seal");

    let err = shard
        .enqueue_mutation(
            FsRequest::CommitTailAppend {
                shard_id: 0,
                inode: file_ino,
                new_size: 50,
                mtime_ms: 105,
                request_id: 0,
            client_id: 0,
            },
            dummy_target(6),
            105,
        )
        .expect_err("tail append after queued seal must fail");
    assert!(matches!(err, FsError::TailSealed(id) if id == file_ino));
    assert_eq!(shard.next_batch.len(), 5);
}

#[test]
fn lsm_shard_same_batch_rename_cycle_rejected() {
    let mut shard = empty_test_shard();
    shard
        .enqueue_mutation(
            FsRequest::Mkdir {
                shard_id: 0,
                parent: 1,
                name: "A".to_string(),
                meta: InodeMeta::new(0, 0, 0o755, 100),
                settings: None,
                request_id: 0,
            client_id: 0,
            },
            dummy_target(1),
            100,
        )
        .expect("mkdir A");
    shard
        .enqueue_mutation(
            FsRequest::Mkdir {
                shard_id: 0,
                parent: 1,
                name: "B".to_string(),
                meta: InodeMeta::new(0, 0, 0o755, 101),
                settings: None,
                request_id: 0,
            client_id: 0,
            },
            dummy_target(2),
            101,
        )
        .expect("mkdir B");

    // First rename A -> B/A (inodes A=2, B=3).
    shard
        .enqueue_mutation(
            FsRequest::Rename {
                shard_id: 0,
                old_parent: 1,
                old_name: "A".to_string(),
                new_parent: 3,
                new_name: "A".to_string(),
                request_id: 0,
            client_id: 0,
            },
            dummy_target(3),
            102,
        )
        .expect("rename A -> B/A");

    // Second rename B -> A/B would form cycle A -> B -> A.
    let err = shard
        .enqueue_mutation(
            FsRequest::Rename {
                shard_id: 0,
                old_parent: 1,
                old_name: "B".to_string(),
                new_parent: 2,
                new_name: "B".to_string(),
                request_id: 0,
            client_id: 0,
            },
            dummy_target(4),
            103,
        )
        .expect_err("cyclic rename in same batch must fail");
    assert!(matches!(err, FsError::InvalidState(_)));
}

#[test]
fn multilane_server_direct_and_forwarded_ops() {
    let cnode_bin = bin_path("cnode");
    let snode_bin = bin_path("snode");
    assert!(
        cnode_bin.exists() && snode_bin.exists(),
        "missing cluster binaries: {}, {} (run via Bazel or build binaries first)",
        cnode_bin.display(),
        snode_bin.display()
    );

    let tmp_dir = std::env::temp_dir().join(format!(
        "morze_lfs_multilane_{}_{}",
        std::process::id(),
        now_ms()
    ));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0x1A2B_3C4D_5E6F_0001,
        peers: vec![AnchorPeer {
            id: 1,
            addr: format!("127.0.0.1:{cnode_port}"),
            raft_secret: None,
        }],
        auth_token: Some(TEST_AUTH_TOKEN.to_string()),
        raft_token: None,
    };
    let anchor_path = tmp_dir.join("anchor.json");
    anchor.save(&anchor_path).expect("save anchor");

    let mut procs = ChildGuard(Vec::new());
    let cnode_child = Command::new(&cnode_bin)
        .args([
            "serve",
            "--id",
            "1",
            "--anchor",
            anchor_path.to_str().unwrap(),
            "--bind",
            &format!("127.0.0.1:{cnode_port}"),
            "--data",
            tmp_dir.join("cnode-1.redb").to_str().unwrap(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn cnode");
    procs.0.push(cnode_child);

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
        procs.0.push(child);
    }

    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(map) = cnode_client.get_map(0) {
            if map.nodes.len() == 3 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "not all 3 snodes registered");
        thread::sleep(Duration::from_millis(100));
    }

    let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let policy: PoolPolicy = serde_json::from_value(serde_json::json!({
        "device_class": null,
        "failure_domain_level": "rack",
        "flush_policy": "Fsync",
        "default_protection": rep32,
        "allowed_protections": [rep32],
        "max_bytes": null,
        "domain_constraints": [],
        "is_meta": true
    }))
    .expect("construct PoolPolicy");
    cnode_client
        .create_pool(1, "fs-meta".to_string(), policy, 64)
        .expect("create pool 1");

    let coord = CnodeCoordClient::from_anchor(&anchor).expect("coord client");
    shard_table::init_fs_root(&coord, 1, 1).expect("init root shard");

    let bind: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let mut lfs = LfsServer::spawn(LfsConfig::new(1, anchor.clone(), bind).with_lanes(4))
        .expect("spawn 4-lane lfsnode");
    assert_eq!(lfs.lane_addrs().len(), 4);
    assert_eq!(lfs.addr(), lfs.lane_addrs()[0]);

    let lane0 = lfs.lane_addrs()[0];
    let lane1 = lfs.lane_addrs()[1];

    // Verify registration in cnode KV contains all 4 lane_addrs.
    let node_entry = cnode_client
        .kv_get(&shard_table::node_key(1))
        .expect("kv_get node")
        .expect("node registered");
    let info: LfsNodeInfo = morze_lfs_proto::disk_codec::decode_node_info_packed(&node_entry.value)
        .expect("parse LfsNodeInfo");
    assert_eq!(info.lane_addrs.len(), 4);
    assert_eq!(info.addr, lane0.to_string());

    // Create /sub on shard 0 (lane 0), then split it into shard 1 (lane 1).
    let sub_id = match call_fs(
        lane0,
        FsRequest::Mkdir {
            shard_id: 0,
            parent: 1,
            name: "sub".to_string(),
            meta: InodeMeta::new(0, 0, 0o755, now_ms()),
            settings: None,
            request_id: 0,
            client_id: 0,
        },
    )
    .expect("mkdir /sub")
    {
        FsResponse::Mkdir(id) => id,
        other => panic!("unexpected response: {other:?}"),
    };

    match call_fs(
        lane0,
        FsRequest::SplitSubtree {
            shard_id: 0,
            parent: 1,
            name: "sub".to_string(),
            child_shard_id: 1,
        },
    )
    .expect("split /sub -> shard 1")
    {
        FsResponse::SplitSubtree => {}
        other => panic!("unexpected response: {other:?}"),
    }

    // Send a shard-1 op to lane 0 (wrong lane) and verify transparent forwarding!
    let file_id = match call_fs(
        lane0,
        FsRequest::Create {
            shard_id: 1,
            parent: sub_id,
            name: "fwd.txt".to_string(),
            meta: InodeMeta::new(0, 0, 0o644, now_ms()),
            now_ms: now_ms(),
            request_id: 0,
            client_id: 0,
        },
    )
    .expect("forwarded create on shard 1 via lane 0")
    {
        FsResponse::Create(id) => id,
        other => panic!("unexpected response: {other:?}"),
    };

    // Read the same file directly from lane 1 (owning lane).
    match call_fs(
        lane1,
        FsRequest::Lookup {
            shard_id: 1,
            parent: sub_id,
            name: "fwd.txt".to_string(),
        },
    )
    .expect("direct lookup on shard 1 via lane 1")
    {
        FsResponse::Lookup(Some(DirEntry::Inode(id))) => assert_eq!(id, file_id),
        other => panic!("unexpected response: {other:?}"),
    }

    // Verify lane ownership via OP_LFS_STATUS.
    let st0 = LfsStatus::from_capnp(&call_lfs(lane0, OP_LFS_STATUS, &[], 5_000).unwrap()).unwrap();
    let st1 = LfsStatus::from_capnp(&call_lfs(lane1, OP_LFS_STATUS, &[], 5_000).unwrap()).unwrap();
    assert!(st0.owned_shards.contains(&0));
    assert!(!st0.owned_shards.contains(&1));
    assert!(st1.owned_shards.contains(&1));
    assert!(!st1.owned_shards.contains(&0));

    // Concurrent creates/stats across shards 0 and 1 (mixing direct and forwarded).
    let t0 = thread::spawn(move || {
        for i in 0..16 {
            let name = format!("root_f{i}");
            let id = match call_fs(
                lane1, // intentionally wrong lane for shard 0
                FsRequest::Create {
                    shard_id: 0,
                    parent: 1,
                    name,
                    meta: InodeMeta::new(0, 0, 0o644, now_ms()),
                    now_ms: now_ms(),
                    request_id: 0,
            client_id: 0,
                },
            )
            .expect("concurrent shard 0 create")
            {
                FsResponse::Create(id) => id,
                other => panic!("unexpected: {other:?}"),
            };
            match call_fs(
                lane0,
                FsRequest::Stat {
                    shard_id: 0,
                    inode: id,
                },
            )
            .expect("concurrent shard 0 stat")
            {
                FsResponse::Stat(ino) => assert_eq!(ino.id, id),
                other => panic!("unexpected: {other:?}"),
            }
        }
    });

    let t1 = thread::spawn(move || {
        for i in 0..16 {
            let name = format!("sub_f{i}");
            let id = match call_fs(
                lane0, // intentionally wrong lane for shard 1
                FsRequest::Create {
                    shard_id: 1,
                    parent: sub_id,
                    name,
                    meta: InodeMeta::new(0, 0, 0o644, now_ms()),
                    now_ms: now_ms(),
                    request_id: 0,
            client_id: 0,
                },
            )
            .expect("concurrent shard 1 create")
            {
                FsResponse::Create(id) => id,
                other => panic!("unexpected: {other:?}"),
            };
            match call_fs(
                lane1,
                FsRequest::Stat {
                    shard_id: 1,
                    inode: id,
                },
            )
            .expect("concurrent shard 1 stat")
            {
                FsResponse::Stat(ino) => assert_eq!(ino.id, id),
                other => panic!("unexpected: {other:?}"),
            }
        }
    });

    t0.join().expect("thread 0 panicked");
    t1.join().expect("thread 1 panicked");

    lfs.stop();
    lfs.join();
    drop(procs);
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

struct TestCluster {
    tmp_dir: PathBuf,
    anchor: Anchor,
    cnode_child: Child,
    snode_children: Vec<Child>,
}

impl TestCluster {
    fn shutdown(mut self) {
        for mut child in self.snode_children.drain(..) {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = self.cnode_child.kill();
        let _ = self.cnode_child.wait();
        let _ = std::fs::remove_dir_all(&self.tmp_dir);
    }
}

fn spawn_test_cluster(tag: &str) -> TestCluster {
    let cnode_bin = bin_path("cnode");
    let snode_bin = bin_path("snode");
    assert!(
        cnode_bin.exists() && snode_bin.exists(),
        "{tag}: missing cluster binaries: {}, {} (run via Bazel or build binaries first)",
        cnode_bin.display(),
        snode_bin.display()
    );

    let tmp_dir = std::env::temp_dir().join(format!(
        "morze_lfs_{tag}_{}_{}",
        std::process::id(),
        now_ms()
    ));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0x1A2B_3C4D_5E6F_0000 ^ ((now_ms() & 0xFFFF) as u128),
        peers: vec![AnchorPeer {
            id: 1,
            addr: format!("127.0.0.1:{cnode_port}"),
            raft_secret: None,
        }],
        auth_token: Some(TEST_AUTH_TOKEN.to_string()),
        raft_token: None,
    };
    let anchor_path = tmp_dir.join("anchor.json");
    anchor.save(&anchor_path).expect("save anchor");

    let cnode_child = Command::new(&cnode_bin)
        .args([
            "serve",
            "--id",
            "1",
            "--anchor",
            anchor_path.to_str().unwrap(),
            "--bind",
            &format!("127.0.0.1:{cnode_port}"),
            "--data",
            tmp_dir.join("cnode-1.redb").to_str().unwrap(),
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

    let mut snode_children = Vec::new();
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
        snode_children.push(child);
    }

    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(map) = cnode_client.get_map(0) {
            if map.nodes.len() == 3 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "not all 3 snodes registered");
        thread::sleep(Duration::from_millis(100));
    }

    let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let policy: PoolPolicy = serde_json::from_value(serde_json::json!({
        "device_class": null,
        "failure_domain_level": "rack",
        "flush_policy": "Fsync",
        "default_protection": rep32,
        "allowed_protections": [rep32],
        "max_bytes": null,
        "domain_constraints": [],
        "is_meta": true
    }))
    .expect("construct PoolPolicy");
    cnode_client
        .create_pool(1, "fs-meta".to_string(), policy, 64)
        .expect("create pool 1");

    let coord = CnodeCoordClient::from_anchor(&anchor).expect("coord client");
    shard_table::init_fs_root(&coord, 1, 1).expect("init root shard");

    TestCluster {
        tmp_dir,
        anchor,
        cnode_child,
        snode_children,
    }
}

fn split_shards_from_root(root_addr: SocketAddr, shard_count: u64) -> Vec<u64> {
    let mut roots = Vec::with_capacity(shard_count as usize);
    roots.push(1u64);
    for child_shard_id in 1..shard_count {
        let dir_name = format!("shard_{child_shard_id}");
        let sub_id = match call_fs(
            root_addr,
            FsRequest::Mkdir {
                shard_id: 0,
                parent: 1,
                name: dir_name.clone(),
                meta: InodeMeta::new(0, 0, 0o755, now_ms()),
                settings: None,
                request_id: 0,
            client_id: 0,
            },
        )
        .expect("mkdir shard root")
        {
            FsResponse::Mkdir(id) => id,
            other => panic!("unexpected mkdir response: {other:?}"),
        };
        match call_fs(
            root_addr,
            FsRequest::SplitSubtree {
                shard_id: 0,
                parent: 1,
                name: dir_name,
                child_shard_id,
            },
        )
        .expect("split subtree")
        {
            FsResponse::SplitSubtree => {}
            other => panic!("unexpected split response: {other:?}"),
        }
        roots.push(sub_id);
    }
    roots
}

#[test]
fn two_lfsnodes_four_lanes_eight_shards_concurrent_and_failover() {
    let cluster = spawn_test_cluster("two_lfsnodes_failover");

    let bind1: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let mut cfg1 = LfsConfig::new(1, cluster.anchor.clone(), bind1).with_lanes(4);
    cfg1.lease_ttl_ms = 2_000;
    let mut lfs1 = LfsServer::spawn(cfg1).expect("spawn lfsnode-1");

    let bind2: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let mut cfg2 = LfsConfig::new(2, cluster.anchor.clone(), bind2).with_lanes(4);
    cfg2.lease_ttl_ms = 2_000;
    let mut lfs2 = LfsServer::spawn(cfg2).expect("spawn lfsnode-2");

    let lfs1_addrs = lfs1.lane_addrs().to_vec();
    let lfs2_addrs = lfs2.lane_addrs().to_vec();
    assert_eq!(lfs1_addrs.len(), 4);
    assert_eq!(lfs2_addrs.len(), 4);

    // Split root shard 0 into 8 total shards (0..=7).
    let shard_roots = split_shards_from_root(lfs1_addrs[0], 8);

    // Assign shards 0..4 to lfsnode-1 and shards 4..8 to lfsnode-2 by sending an initial stat.
    for shard_id in 0..8u64 {
        let addr = if shard_id < 4 {
            lfs1_addrs[(shard_id % 4) as usize]
        } else {
            lfs2_addrs[(shard_id % 4) as usize]
        };
        match call_fs(
            addr,
            FsRequest::Stat {
                shard_id,
                inode: shard_roots[shard_id as usize],
            },
        )
        .expect("warm shard ownership")
        {
            FsResponse::Stat(ino) => assert_eq!(ino.id, shard_roots[shard_id as usize]),
            other => panic!("unexpected warm stat response: {other:?}"),
        }
    }

    // Run concurrent create + stat + lookup ops across all 8 shards.
    let files_per_shard = 12usize;
    let mut handles = Vec::new();
    for shard_id in 0..8u64 {
        let parent = shard_roots[shard_id as usize];
        let owner_addr = if shard_id < 4 {
            lfs1_addrs[(shard_id % 4) as usize]
        } else {
            lfs2_addrs[(shard_id % 4) as usize]
        };
        handles.push(thread::spawn(move || {
            let mut created = Vec::with_capacity(files_per_shard);
            for i in 0..files_per_shard {
                let name = format!("s{shard_id}_f{i}");
                let id = match call_fs(
                    owner_addr,
                    FsRequest::Create {
                        shard_id,
                        parent,
                        name: name.clone(),
                        meta: InodeMeta::new(0, 0, 0o644, now_ms()),
                        now_ms: now_ms(),
                        request_id: 0,
            client_id: 0,
                    },
                )
                .unwrap_or_else(|e| panic!("create shard {shard_id} file {i}: {e}"))
                {
                    FsResponse::Create(id) => id,
                    other => panic!("unexpected create response: {other:?}"),
                };
                match call_fs(owner_addr, FsRequest::Stat { shard_id, inode: id })
                    .unwrap_or_else(|e| panic!("stat shard {shard_id} file {i}: {e}"))
                {
                    FsResponse::Stat(ino) => assert_eq!(ino.id, id),
                    other => panic!("unexpected stat response: {other:?}"),
                }
                match call_fs(
                    owner_addr,
                    FsRequest::Lookup {
                        shard_id,
                        parent,
                        name: name.clone(),
                    },
                )
                .unwrap_or_else(|e| panic!("lookup shard {shard_id} file {i}: {e}"))
                {
                    FsResponse::Lookup(Some(DirEntry::Inode(got))) => assert_eq!(got, id),
                    other => panic!("unexpected lookup response: {other:?}"),
                }
                created.push((name, id));
            }
            (shard_id, parent, created)
        }));
    }

    let mut committed = Vec::new();
    for h in handles {
        committed.push(h.join().expect("worker panicked"));
    }

    // Verify all 4 lanes on both lfsnodes own their expected shard.
    for lane in 0..4usize {
        let st1 =
            LfsStatus::from_capnp(&call_lfs(lfs1_addrs[lane], OP_LFS_STATUS, &[], 5_000).unwrap())
                .unwrap();
        assert!(
            st1.owned_shards.contains(&(lane as u64)),
            "lfsnode-1 lane {lane} missing shard {lane}: {:?}",
            st1.owned_shards
        );
        let st2 =
            LfsStatus::from_capnp(&call_lfs(lfs2_addrs[lane], OP_LFS_STATUS, &[], 5_000).unwrap())
                .unwrap();
        assert!(
            st2.owned_shards.contains(&((lane + 4) as u64)),
            "lfsnode-2 lane {lane} missing shard {}: {:?}",
            lane + 4,
            st2.owned_shards
        );
    }

    // Kill lfsnode-1 and wait past lease TTL expiry (2000ms).
    lfs1.stop();
    lfs1.join();
    thread::sleep(Duration::from_millis(2_400));

    // Verify lfsnode-2 takes over orphaned shards 0..4, all committed files are readable,
    // and new writes succeed on every shard with 0 lost ops.
    for (shard_id, parent, files) in committed {
        let addr = lfs2_addrs[(shard_id % 4) as usize];
        for (name, expected_id) in files {
            match call_fs(
                addr,
                FsRequest::Stat {
                    shard_id,
                    inode: expected_id,
                },
            )
            .unwrap_or_else(|e| panic!("post-failover stat shard {shard_id} {name}: {e}"))
            {
                FsResponse::Stat(ino) => assert_eq!(ino.id, expected_id),
                other => panic!("unexpected post-failover stat: {other:?}"),
            }
            match call_fs(
                addr,
                FsRequest::Lookup {
                    shard_id,
                    parent,
                    name: name.clone(),
                },
            )
            .unwrap_or_else(|e| panic!("post-failover lookup shard {shard_id} {name}: {e}"))
            {
                FsResponse::Lookup(Some(DirEntry::Inode(got))) => assert_eq!(got, expected_id),
                other => panic!("unexpected post-failover lookup: {other:?}"),
            }
        }

        // Write new files on every shard after failover.
        for j in 0..4usize {
            let new_name = format!("post_failover_s{shard_id}_f{j}");
            let new_id = match call_fs(
                addr,
                FsRequest::Create {
                    shard_id,
                    parent,
                    name: new_name.clone(),
                    meta: InodeMeta::new(0, 0, 0o644, now_ms()),
                    now_ms: now_ms(),
                    request_id: 0,
            client_id: 0,
                },
            )
            .unwrap_or_else(|e| panic!("post-failover create shard {shard_id} {new_name}: {e}"))
            {
                FsResponse::Create(id) => id,
                other => panic!("unexpected post-failover create: {other:?}"),
            };
            match call_fs(
                addr,
                FsRequest::Lookup {
                    shard_id,
                    parent,
                    name: new_name,
                },
            )
            .unwrap_or_else(|e| panic!("post-failover verify lookup shard {shard_id}: {e}"))
            {
                FsResponse::Lookup(Some(DirEntry::Inode(got))) => assert_eq!(got, new_id),
                other => panic!("unexpected post-failover verify lookup: {other:?}"),
            }
        }
    }

    lfs2.stop();
    lfs2.join();
    cluster.shutdown();
}

#[test]
fn multilane_lfsnode_survives_snode_kill_under_write_load() {
    let mut cluster = spawn_test_cluster("snode_kill");

    let bind: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let mut lfs = LfsServer::spawn(LfsConfig::new(1, cluster.anchor.clone(), bind).with_lanes(4))
        .expect("spawn 4-lane lfsnode");
    let lane_addrs = lfs.lane_addrs().to_vec();
    assert_eq!(lane_addrs.len(), 4);

    // Create 4 shards (1 per lane).
    let shard_roots = split_shards_from_root(lane_addrs[0], 4);
    for shard_id in 0..4u64 {
        let addr = lane_addrs[(shard_id % 4) as usize];
        match call_fs(
            addr,
            FsRequest::Stat {
                shard_id,
                inode: shard_roots[shard_id as usize],
            },
        )
        .expect("warm shard")
        {
            FsResponse::Stat(ino) => assert_eq!(ino.id, shard_roots[shard_id as usize]),
            other => panic!("unexpected warm stat: {other:?}"),
        }
    }

    // Spawn concurrent create + stat load across all 4 lanes.
    let ops_per_shard = 40usize;
    let mut handles = Vec::new();
    for shard_id in 0..4u64 {
        let parent = shard_roots[shard_id as usize];
        let addr = lane_addrs[(shard_id % 4) as usize];
        handles.push(thread::spawn(move || {
            let mut created = Vec::with_capacity(ops_per_shard);
            for i in 0..ops_per_shard {
                let name = format!("surv_{shard_id}_{i}");
                let id = match call_fs(
                    addr,
                    FsRequest::Create {
                        shard_id,
                        parent,
                        name: name.clone(),
                        meta: InodeMeta::new(0, 0, 0o644, now_ms()),
                        now_ms: now_ms(),
                        request_id: 0,
            client_id: 0,
                    },
                )
                .unwrap_or_else(|e| panic!("create shard {shard_id} op {i} failed: {e}"))
                {
                    FsResponse::Create(id) => id,
                    other => panic!("unexpected create response: {other:?}"),
                };
                match call_fs(addr, FsRequest::Stat { shard_id, inode: id })
                    .unwrap_or_else(|e| panic!("stat shard {shard_id} op {i} failed: {e}"))
                {
                    FsResponse::Stat(ino) => assert_eq!(ino.id, id),
                    other => panic!("unexpected stat response: {other:?}"),
                }
                created.push((name, id));
            }
            (shard_id, parent, created)
        }));
    }

    // Kill 1 of the 3 snodes mid-workload.
    thread::sleep(Duration::from_millis(50));
    let mut victim = cluster.snode_children.pop().expect("victim snode");
    let _ = victim.kill();
    let _ = victim.wait();

    let mut committed = Vec::new();
    for h in handles {
        committed.push(h.join().expect("workload thread panicked"));
    }

    // Verify all committed files read back intact with w=2 quorum.
    for (shard_id, parent, files) in committed {
        let addr = lane_addrs[(shard_id % 4) as usize];
        for (name, expected_id) in files {
            match call_fs(
                addr,
                FsRequest::Lookup {
                    shard_id,
                    parent,
                    name: name.clone(),
                },
            )
            .unwrap_or_else(|e| panic!("verify lookup shard {shard_id} {name}: {e}"))
            {
                FsResponse::Lookup(Some(DirEntry::Inode(got))) => assert_eq!(got, expected_id),
                other => panic!("unexpected verify lookup: {other:?}"),
            }
            match call_fs(
                addr,
                FsRequest::Stat {
                    shard_id,
                    inode: expected_id,
                },
            )
            .unwrap_or_else(|e| panic!("verify stat shard {shard_id} {name}: {e}"))
            {
                FsResponse::Stat(ino) => assert_eq!(ino.id, expected_id),
                other => panic!("unexpected verify stat: {other:?}"),
            }
        }
    }

    lfs.stop();
    lfs.join();
    cluster.shutdown();
}

#[test]
fn same_batch_create_unlink_recreate_and_rename_over_uncommitted() {
    let mut shard = empty_test_shard();
    let t0 = 500u64;

    // 1. Create("x") -> id_x1
    shard
        .enqueue_mutation(
            FsRequest::Create {
                shard_id: 0,
                parent: 1,
                name: "x".to_string(),
                meta: InodeMeta::new(0, 0, 0o644, t0),
                now_ms: t0,
                request_id: 0,
            client_id: 0,
            },
            dummy_target(1),
            t0,
        )
        .expect("create x1");
    let id_x1 = match shard.next_batch.last().unwrap().op {
        lfsnode::wal::WalOp::Create { inode, .. } => inode,
        _ => panic!("expected Create op"),
    };

    // 2. Unlink("x") -> removes id_x1
    shard
        .enqueue_mutation(
            FsRequest::Unlink {
                shard_id: 0,
                parent: 1,
                name: "x".to_string(),
                request_id: 0,
            client_id: 0,
            },
            dummy_target(2),
            t0 + 1,
        )
        .expect("unlink x1");

    // 3. Create("x") -> id_x2 (must be distinct from id_x1)
    shard
        .enqueue_mutation(
            FsRequest::Create {
                shard_id: 0,
                parent: 1,
                name: "x".to_string(),
                meta: InodeMeta::new(0, 0, 0o644, t0 + 2),
                now_ms: t0 + 2,
                request_id: 0,
            client_id: 0,
            },
            dummy_target(3),
            t0 + 2,
        )
        .expect("create x2");
    let id_x2 = match shard.next_batch.last().unwrap().op {
        lfsnode::wal::WalOp::Create { inode, .. } => inode,
        _ => panic!("expected Create op"),
    };

    // 4. Create("y") -> id_y
    shard
        .enqueue_mutation(
            FsRequest::Create {
                shard_id: 0,
                parent: 1,
                name: "y".to_string(),
                meta: InodeMeta::new(0, 0, 0o644, t0 + 3),
                now_ms: t0 + 3,
                request_id: 0,
            client_id: 0,
            },
            dummy_target(4),
            t0 + 3,
        )
        .expect("create y");
    let id_y = match shard.next_batch.last().unwrap().op {
        lfsnode::wal::WalOp::Create { inode, .. } => inode,
        _ => panic!("expected Create op"),
    };

    // 5. Rename("y" -> "x") overwriting uncommitted x2
    shard
        .enqueue_mutation(
            FsRequest::Rename {
                shard_id: 0,
                old_parent: 1,
                old_name: "y".to_string(),
                new_parent: 1,
                new_name: "x".to_string(),
                request_id: 0,
            client_id: 0,
            },
            dummy_target(5),
            t0 + 4,
        )
        .expect("rename y -> x");

    assert_ne!(id_x1, id_x2);
    assert_ne!(id_x1, id_y);
    assert_ne!(id_x2, id_y);
    assert_eq!(shard.next_batch.len(), 5);

    // Apply all queued mutations in order to verify final engine + cache state.
    let ops: Vec<lfsnode::wal::WalOp> = shard.next_batch.iter().map(|m| m.op.clone()).collect();
    for op in &ops {
        lfsnode::lsm_shard::apply_wal_op(&mut shard.engine, &mut shard.hot_cache, op);
    }
    assert_eq!(shard.engine.lookup(1, "x").expect("lookup x"), id_y);
    assert!(matches!(
        shard.engine.lookup(1, "y"),
        Err(FsError::NotFound { .. })
    ));
    assert!(matches!(
        shard.engine.stat(id_x1),
        Err(FsError::InodeNotFound(_))
    ));
    assert!(matches!(
        shard.engine.stat(id_x2),
        Err(FsError::InodeNotFound(_))
    ));
    assert_eq!(shard.engine.stat(id_y).expect("stat y").id, id_y);
    assert_eq!(
        shard.hot_cache.get_dirent(1, "x"),
        Some(&DirEntry::Inode(id_y))
    );
    assert!(shard.hot_cache.get_dirent(1, "y").is_none());
    assert!(shard.hot_cache.get_inode(id_x1).is_none());
    assert!(shard.hot_cache.get_inode(id_x2).is_none());
    assert!(shard.hot_cache.get_inode(id_y).is_some());
}

fn call_lfs_pipelined(
    addr: SocketAddr,
    requests: &[(u8, Vec<u8>)],
    timeout_ms: u64,
) -> Result<usize, String> {
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65_507)
        .map_err(|e| format!("bind failed: {e}"))?;
    let mut session = Session::client(bearer, Budget::new(64, 4096), addr);
    session.set_auth_token(Some(TEST_AUTH_TOKEN.as_bytes().to_vec()));
    let total = requests.len();
    let mut next_idx = 0usize;
    let mut completed = 0usize;
    let mut in_flight = 0usize;
    let deadline = now_ms().saturating_add(timeout_ms);
    let mut spins = 0u32;

    while completed < total {
        let now = now_ms();
        while next_idx < total && in_flight < 48 {
            let (op, ref payload) = requests[next_idx];
            match session.submit_small(op, 0, 0, payload, timeout_ms, now, false) {
                Ok(_) => {
                    next_idx += 1;
                    in_flight += 1;
                }
                Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => break,
                Err(e) => return Err(format!("submit error: {e:?}")),
            }
        }
        let mut progressed = false;
        for ev in session.poll(now) {
            match ev {
                Event::Completed { reply, .. } => {
                    progressed = true;
                    in_flight = in_flight.saturating_sub(1);
                    match reply {
                        Reply::Ok { .. } => completed += 1,
                        Reply::Err { code, message } => {
                            return Err(format!("rpc error {code:#x}: {message}"));
                        }
                        other => return Err(format!("unexpected reply: {other:?}")),
                    }
                }
                Event::TimedOut { request_id, .. } => {
                    return Err(format!("timeout for request {request_id}"));
                }
                Event::HandshakeFailed { reason } => {
                    return Err(format!("handshake failed: {reason:?}"));
                }
                _ => {}
            }
        }
        if now >= deadline {
            return Err(format!(
                "deadline exceeded ({completed}/{total} completed, {in_flight} in flight)"
            ));
        }
        if progressed {
            spins = 0;
        } else if spins < 64 {
            spins += 1;
            std::hint::spin_loop();
        } else {
            thread::sleep(Duration::from_micros(50));
        }
    }
    Ok(completed)
}

#[test]
fn bidirectional_cross_lane_forward_no_deadlock() {
    let cluster = spawn_test_cluster("bidir_fwd");

    let bind: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let mut lfs = LfsServer::spawn(LfsConfig::new(1, cluster.anchor.clone(), bind).with_lanes(2))
        .expect("spawn 2-lane lfsnode");
    let lane0 = lfs.lane_addrs()[0];
    let lane1 = lfs.lane_addrs()[1];

    // Split /sub into shard 1 (owned by lane 1); shard 0 is owned by lane 0.
    let shard_roots = split_shards_from_root(lane0, 2);
    let sub_root = shard_roots[1];

    // Warm shard 1 on lane 1 so both lanes own their shards before flooding.
    match call_fs(
        lane1,
        FsRequest::Stat {
            shard_id: 1,
            inode: sub_root,
        },
    )
    .expect("warm shard 1")
    {
        FsResponse::Stat(ino) => assert_eq!(ino.id, sub_root),
        other => panic!("unexpected warm stat: {other:?}"),
    }

    // 4 threads per direction * 400 pipelined requests = 1,600 requests each way (> 1,024 rtrb cap).
    let threads_per_dir = 4usize;
    let reqs_per_thread = 400usize;
    let mut handles = Vec::new();

    for _ in 0..threads_per_dir {
        // Hammer lane 0 with requests for shard 1 (forwarded 0 -> 1, replies 1 -> 0).
        let reqs_0_to_1: Vec<(u8, Vec<u8>)> = (0..reqs_per_thread)
            .map(|_| {
                let r = FsRequest::Stat {
                    shard_id: 1,
                    inode: sub_root,
                };
                (r.op(), r.to_capnp())
            })
            .collect();
        handles.push(thread::spawn(move || {
            call_lfs_pipelined(lane0, &reqs_0_to_1, 15_000)
                .expect("lane0->lane1 pipelined forward")
        }));

        // Hammer lane 1 with requests for shard 0 (forwarded 1 -> 0, replies 0 -> 1).
        let reqs_1_to_0: Vec<(u8, Vec<u8>)> = (0..reqs_per_thread)
            .map(|_| {
                let r = FsRequest::Stat {
                    shard_id: 0,
                    inode: 1,
                };
                (r.op(), r.to_capnp())
            })
            .collect();
        handles.push(thread::spawn(move || {
            call_lfs_pipelined(lane1, &reqs_1_to_0, 15_000)
                .expect("lane1->lane0 pipelined forward")
        }));
    }

    let mut total_completed = 0usize;
    for h in handles {
        total_completed += h.join().expect("bidirectional forward worker panicked");
    }
    assert_eq!(total_completed, threads_per_dir * reqs_per_thread * 2);

    lfs.stop();
    lfs.join();
    cluster.shutdown();
}

#[test]
fn wal_segment_rollover_during_group_commit() {
    let cluster = spawn_test_cluster("wal_rollover");

    let bind: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let mut lfs = LfsServer::spawn(LfsConfig::new(1, cluster.anchor.clone(), bind).with_lanes(1))
        .expect("spawn 1-lane lfsnode");
    let lane0 = lfs.lane_addrs()[0];

    // Warm shard 0.
    match call_fs(
        lane0,
        FsRequest::Stat {
            shard_id: 0,
            inode: 1,
        },
    )
    .expect("warm shard 0")
    {
        FsResponse::Stat(ino) => assert_eq!(ino.id, 1),
        other => panic!("unexpected warm stat: {other:?}"),
    }

    // Spawn concurrent writers while forcing multiple WAL segment rollovers via Checkpoint.
    let writer_threads = 4usize;
    let ops_per_thread = 25usize;
    let mut handles = Vec::new();
    for t in 0..writer_threads {
        handles.push(thread::spawn(move || {
            let mut created = Vec::with_capacity(ops_per_thread);
            for i in 0..ops_per_thread {
                let name = format!("roll_t{t}_f{i}");
                let id = match call_fs(
                    lane0,
                    FsRequest::Create {
                        shard_id: 0,
                        parent: 1,
                        name: name.clone(),
                        meta: InodeMeta::new(0, 0, 0o644, now_ms()),
                        now_ms: now_ms(),
                        request_id: 0,
            client_id: 0,
                    },
                )
                .unwrap_or_else(|e| panic!("create {name} failed during rollover: {e}"))
                {
                    FsResponse::Create(id) => id,
                    other => panic!("unexpected create response: {other:?}"),
                };
                created.push((name, id));
            }
            created
        }));
    }

    // Trigger 3 checkpoint/rollover cycles mid-burst.
    for r in 0..3 {
        thread::sleep(Duration::from_millis(15));
        match call_fs(lane0, FsRequest::Checkpoint { shard_id: 0 })
            .unwrap_or_else(|e| panic!("checkpoint rollover {r} failed: {e}"))
        {
            FsResponse::Checkpoint(_) => {}
            other => panic!("unexpected checkpoint response: {other:?}"),
        }
    }

    let mut all_files = Vec::new();
    for h in handles {
        all_files.extend(h.join().expect("writer thread panicked"));
    }
    assert_eq!(all_files.len(), writer_threads * ops_per_thread);

    // Verify all files survived rollover and read back intact.
    for (name, expected_id) in all_files {
        match call_fs(
            lane0,
            FsRequest::Lookup {
                shard_id: 0,
                parent: 1,
                name: name.clone(),
            },
        )
        .unwrap_or_else(|e| panic!("lookup {name} after rollover failed: {e}"))
        {
            FsResponse::Lookup(Some(DirEntry::Inode(got))) => assert_eq!(got, expected_id),
            other => panic!("unexpected lookup after rollover: {other:?}"),
        }
    }

    lfs.stop();
    lfs.join();
    cluster.shutdown();
}

#[test]
fn lfsnode_restart_with_changed_lane_count() {
    let cluster = spawn_test_cluster("restart_lanes");

    let mut cnode_client = CnodeClient::from_anchor(&cluster.anchor).expect("cnode client");

    // Start lfsnode-1 with lanes = 2.
    let bind2: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let mut cfg2 = LfsConfig::new(1, cluster.anchor.clone(), bind2).with_lanes(2);
    cfg2.lease_ttl_ms = 2_000;
    let mut lfs_2 = LfsServer::spawn(cfg2).expect("spawn 2-lane lfsnode");
    assert_eq!(lfs_2.lane_addrs().len(), 2);

    let info_2: LfsNodeInfo = morze_lfs_proto::disk_codec::decode_node_info_packed(
        &cnode_client
            .kv_get(&shard_table::node_key(1))
            .expect("kv_get node 1")
            .expect("node 1 registered")
            .value,
    )
    .expect("parse LfsNodeInfo");
    assert_eq!(info_2.lane_addrs.len(), 2);

    let shard_roots = split_shards_from_root(lfs_2.lane_addrs()[0], 4);
    let mut created = Vec::new();
    for shard_id in 0..4u64 {
        let parent = shard_roots[shard_id as usize];
        let name = format!("persist_s{shard_id}.txt");
        let addr = lfs_2.lane_addrs()[(shard_id % 2) as usize];
        let id = match call_fs(
            addr,
            FsRequest::Create {
                shard_id,
                parent,
                name: name.clone(),
                meta: InodeMeta::new(0, 0, 0o644, now_ms()),
                now_ms: now_ms(),
                request_id: 0,
            client_id: 0,
            },
        )
        .expect("create before restart")
        {
            FsResponse::Create(id) => id,
            other => panic!("unexpected create response: {other:?}"),
        };
        created.push((shard_id, parent, name, id));
    }

    // Stop 2-lane server and wait past lease TTL.
    lfs_2.stop();
    lfs_2.join();
    thread::sleep(Duration::from_millis(2_300));

    // Restart lfsnode-1 with lanes = 4.
    let bind4: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let mut cfg4 = LfsConfig::new(1, cluster.anchor.clone(), bind4).with_lanes(4);
    cfg4.lease_ttl_ms = 2_000;
    let mut lfs_4 = LfsServer::spawn(cfg4).expect("spawn 4-lane lfsnode");
    assert_eq!(lfs_4.lane_addrs().len(), 4);

    // Verify cnode registration updated to 4 lane_addrs.
    let info_4: LfsNodeInfo = morze_lfs_proto::disk_codec::decode_node_info_packed(
        &cnode_client
            .kv_get(&shard_table::node_key(1))
            .expect("kv_get node 1 after restart")
            .expect("node 1 registered after restart")
            .value,
    )
    .expect("parse updated LfsNodeInfo");
    assert_eq!(info_4.lane_addrs.len(), 4);
    let addrs_4: Vec<SocketAddr> = info_4
        .lane_addrs
        .iter()
        .map(|s| s.parse().expect("valid SocketAddr"))
        .collect();

    // Verify all pre-restart files read back intact and new writes succeed on all 4 lanes.
    for (shard_id, parent, name, expected_id) in created {
        let owner_addr = addrs_4[(shard_id % 4) as usize];
        match call_fs(
            owner_addr,
            FsRequest::Lookup {
                shard_id,
                parent,
                name: name.clone(),
            },
        )
        .unwrap_or_else(|e| panic!("lookup {name} after restart failed: {e}"))
        {
            FsResponse::Lookup(Some(DirEntry::Inode(got))) => assert_eq!(got, expected_id),
            other => panic!("unexpected lookup after restart: {other:?}"),
        }

        // Write a new file via a non-owning lane to verify forwarding works on 4-lane restart.
        let wrong_addr = addrs_4[((shard_id + 1) % 4) as usize];
        let new_name = format!("after_s{shard_id}.txt");
        let new_id = match call_fs(
            wrong_addr,
            FsRequest::Create {
                shard_id,
                parent,
                name: new_name.clone(),
                meta: InodeMeta::new(0, 0, 0o644, now_ms()),
                now_ms: now_ms(),
                request_id: 0,
            client_id: 0,
            },
        )
        .unwrap_or_else(|e| panic!("create {new_name} after restart failed: {e}"))
        {
            FsResponse::Create(id) => id,
            other => panic!("unexpected create after restart: {other:?}"),
        };
        match call_fs(
            owner_addr,
            FsRequest::Stat {
                shard_id,
                inode: new_id,
            },
        )
        .unwrap_or_else(|e| panic!("stat {new_name} after restart failed: {e}"))
        {
            FsResponse::Stat(ino) => assert_eq!(ino.id, new_id),
            other => panic!("unexpected stat after restart: {other:?}"),
        }
    }

    // Verify each of the 4 lanes owns its expected shard.
    for (lane, &addr) in addrs_4.iter().enumerate().take(4usize) {
        let st = LfsStatus::from_capnp(&call_lfs(addr, OP_LFS_STATUS, &[], 5_000).unwrap())
            .unwrap();
        assert!(
            st.owned_shards.contains(&(lane as u64)),
            "restarted lane {lane} missing shard {lane}: {:?}",
            st.owned_shards
        );
    }

    lfs_4.stop();
    lfs_4.join();
    cluster.shutdown();
}

#[test]
fn graceful_shutdown_releases_leases_for_fast_failover() {
    let cluster = spawn_test_cluster("graceful_release");

    let bind1: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let mut cfg1 = LfsConfig::new(1, cluster.anchor.clone(), bind1).with_lanes(2);
    cfg1.lease_ttl_ms = 30_000;
    let mut lfs1 = LfsServer::spawn(cfg1).expect("spawn lfsnode-1");

    let file_id = match call_fs(
        lfs1.addr(),
        FsRequest::Create {
            shard_id: 0,
            parent: 1,
            name: "fast_failover.txt".to_string(),
            meta: InodeMeta::new(0, 0, 0o644, now_ms()),
            now_ms: now_ms(),
            request_id: 0,
            client_id: 0,
        },
    )
    .expect("create on lfsnode-1")
    {
        FsResponse::Create(id) => id,
        other => panic!("unexpected create response: {other:?}"),
    };

    // Stop lfsnode-1 gracefully; it must drain and release shard 0 lease immediately.
    let stop_start = Instant::now();
    lfs1.stop();
    lfs1.join();

    // Immediately start lfsnode-2 with the same 30s lease TTL and take over shard 0.
    let bind2: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let mut cfg2 = LfsConfig::new(2, cluster.anchor.clone(), bind2).with_lanes(2);
    cfg2.lease_ttl_ms = 30_000;
    let mut lfs2 = LfsServer::spawn(cfg2).expect("spawn lfsnode-2");

    match call_fs(
        lfs2.addr(),
        FsRequest::Lookup {
            shard_id: 0,
            parent: 1,
            name: "fast_failover.txt".to_string(),
        },
    )
    .expect("lookup on lfsnode-2 after graceful release")
    {
        FsResponse::Lookup(Some(DirEntry::Inode(got))) => assert_eq!(got, file_id),
        other => panic!("unexpected lookup response on lfsnode-2: {other:?}"),
    }

    let elapsed = stop_start.elapsed();
    assert!(
        elapsed < Duration::from_secs(2),
        "expected fast failover < 2s after ReleaseLease, took {elapsed:?}"
    );

    lfs2.stop();
    lfs2.join();
    cluster.shutdown();
}

#[test]
fn metrics_prometheus_scrape_returns_counters() {
    use std::io::{Read, Write};
    use std::net::TcpStream;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    let registry = Arc::new(lfsnode::MetricsRegistry::new(2));
    let mut l0 = registry.lane_writer(0);
    l0.inc_ops();
    l0.inc_ops();
    l0.inc_reads();
    l0.inc_writes();
    l0.inc_group_commit_batches();
    l0.inc_hot_cache_hits();
    l0.inc_hot_cache_misses();
    l0.inc_snode_retries();
    l0.inc_overloaded();
    l0.inc_splits_completed();
    l0.flush();

    let mut l1 = registry.lane_writer(1);
    l1.inc_ops();
    l1.flush();

    let _stop = Arc::new(AtomicBool::new(false));
    let bind: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut server = lfsnode::RunningMetricsServer::start(
        bind,
        Arc::clone(&registry),
        true,
        None,
        None,
        None,
    )
    .expect("spawn metrics listener");
    let addr = server.local_addr();

    let mut stream = TcpStream::connect(addr).expect("connect metrics");
    stream
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .expect("write HTTP GET");
    let mut resp = String::new();
    stream.read_to_string(&mut resp).expect("read HTTP response");

    _stop.store(true, Ordering::SeqCst);
    server.shutdown();

    assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "bad status: {resp}");
    for expected in [
        "lfsnode_ops_total{lane=\"0\"} 2",
        "lfsnode_ops_total{lane=\"1\"} 1",
        "lfsnode_reads_total{lane=\"0\"} 1",
        "lfsnode_writes_total{lane=\"0\"} 1",
        "lfsnode_group_commit_batches{lane=\"0\"} 1",
        "lfsnode_hot_cache_hits{lane=\"0\"} 1",
        "lfsnode_hot_cache_misses{lane=\"0\"} 1",
        "lfsnode_snode_retries{lane=\"0\"} 1",
        "lfsnode_overloaded_total{lane=\"0\"} 1",
        "lfsnode_splits_completed{lane=\"0\"} 1",
    ] {
        assert!(
            resp.contains(expected),
            "missing metric line `{expected}` in:\n{resp}"
        );
    }
}

#[test]
fn warm_follower_tails_wal_and_promotes_on_crash() {
    let cluster = spawn_test_cluster("warm_follower");

    let bind1: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let cfg1 = LfsConfig::new(1, cluster.anchor.clone(), bind1)
        .with_lanes(2);
    let mut lfs1 = LfsServer::spawn(cfg1).expect("spawn lfsnode-1");

    let bind2: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let cfg2 = LfsConfig::new(2, cluster.anchor.clone(), bind2)
        .with_lanes(2)
        .with_follow_shards(true);
    let mut lfs2 = LfsServer::spawn(cfg2).expect("spawn lfsnode-2");

    // Write 20 files on lfsnode-1.
    let mut file_ids = Vec::with_capacity(20);
    for i in 0..20 {
        let name = format!("warm_{i}.txt");
        let id = match call_fs(
            lfs1.addr(),
            FsRequest::Create {
                shard_id: 0,
                parent: 1,
                name,
                meta: InodeMeta::new(0, 0, 0o644, now_ms()),
                now_ms: now_ms(),
                request_id: 0,
            client_id: 0,
            },
        )
        .expect("create file on lfsnode-1")
        {
            FsResponse::Create(id) => id,
            other => panic!("unexpected create response: {other:?}"),
        };
        file_ids.push(id);
    }

    // Wait briefly for lfsnode-2's ctrl thread to tail WAL into standby_shards.
    thread::sleep(Duration::from_millis(900));

    // Stop lfsnode-1 and verify lfsnode-2 promotes its warm standby and serves all 20 files.
    lfs1.stop();
    lfs1.join();

    for (i, &expected_id) in file_ids.iter().enumerate() {
        let name = format!("warm_{i}.txt");
        match call_fs(
            lfs2.addr(),
            FsRequest::Lookup {
                shard_id: 0,
                parent: 1,
                name,
            },
        )
        .expect("lookup on promoted lfsnode-2")
        {
            FsResponse::Lookup(Some(DirEntry::Inode(got))) => assert_eq!(got, expected_id),
            other => panic!("unexpected lookup response for warm_{i}.txt: {other:?}"),
        }
    }

    lfs2.stop();
    lfs2.join();
    cluster.shutdown();
}

#[test]
fn auto_split_triggers_on_hot_directory() {
    let cluster = spawn_test_cluster("auto_split");

    let bind: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let cfg = LfsConfig::new(1, cluster.anchor.clone(), bind)
        .with_lanes(2)
        .with_auto_split(true);
    let mut lfs = LfsServer::spawn(cfg).expect("spawn lfsnode with auto_split");

    let hot_id = match call_fs(
        lfs.addr(),
        FsRequest::Mkdir {
            shard_id: 0,
            parent: 1,
            name: "hot".to_string(),
            meta: InodeMeta::new(0, 0, 0o755, now_ms()),
            settings: None,
            request_id: 0,
            client_id: 0,
        },
    )
    .expect("mkdir /hot")
    {
        FsResponse::Mkdir(id) => id,
        other => panic!("unexpected mkdir response: {other:?}"),
    };

    let settings = lfsnode::DirSettings {
        split_threshold: Some(5),
        ..lfsnode::DirSettings::default()
    };
    match call_fs(
        lfs.addr(),
        FsRequest::SetDirSettings {
            shard_id: 0,
            dir: hot_id,
            settings,
            request_id: 0,
            client_id: 0,
        },
    )
    .expect("set split_threshold on /hot")
    {
        FsResponse::SetDirSettings => {}
        other => panic!("unexpected SetDirSettings response: {other:?}"),
    }

    let coord = CnodeCoordClient::from_anchor(&cluster.anchor).expect("coord client");
    for i in 0..30 {
        let name = format!("f_{i}.txt");
        match call_fs(
            lfs.addr(),
            FsRequest::Create {
                shard_id: 0,
                parent: hot_id,
                name,
                meta: InodeMeta::new(0, 0, 0o644, now_ms()),
                now_ms: now_ms(),
                request_id: 0,
            client_id: 0,
            },
        ) {
            Ok(FsResponse::Create(_)) => {}
            Err(e) if e.contains("not found") || e.contains("InodeNotFound") => {
                // Once /hot is auto-split out of shard 0, writes targeting shard 0
                // see it moved to the child shard.
                break;
            }
            other => panic!("unexpected create response on /hot (i={i}): {other:?}"),
        }
        let table = shard_table::load_shard_table(&coord);
        if table.len() >= 2 {
            break;
        }
    }

    let table = shard_table::load_shard_table(&coord);
    assert!(
        table.len() >= 2,
        "expected auto-split to create a child shard in cnode KV, got table: {table:?}"
    );
    let splits_completed = lfs.metrics().total_splits_completed();
    assert!(
        splits_completed >= 1,
        "expected splits_completed >= 1, got {splits_completed}"
    );

    lfs.stop();
    lfs.join();
    cluster.shutdown();
}

#[test]
fn lfsnode_observes_pool_created_after_server_spawn() {
    let cnode_bin = bin_path("cnode");
    let snode_bin = bin_path("snode");
    assert!(
        cnode_bin.exists() && snode_bin.exists(),
        "lfsnode_observes_pool_created_after_server_spawn: missing cluster binaries: {}, {} (run via Bazel or build binaries first)",
        cnode_bin.display(),
        snode_bin.display()
    );

    let tmp_dir = std::env::temp_dir().join(format!(
        "morze_lfs_late_pool_{}_{}",
        std::process::id(),
        now_ms()
    ));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();

    let cnode_port = free_udp_port();
    let anchor = Anchor {
        cluster_uuid: 0x1A2B_3C4D_5E6F_0099,
        peers: vec![AnchorPeer {
            id: 1,
            addr: format!("127.0.0.1:{cnode_port}"),
            raft_secret: None,
        }],
        auth_token: Some(TEST_AUTH_TOKEN.to_string()),
        raft_token: None,
    };
    let anchor_path = tmp_dir.join("anchor.json");
    anchor.save(&anchor_path).expect("save anchor");

    let mut procs = ChildGuard(Vec::new());
    procs.0.push(
        Command::new(&cnode_bin)
            .args([
                "serve",
                "--id",
                "1",
                "--anchor",
                anchor_path.to_str().unwrap(),
                "--bind",
                &format!("127.0.0.1:{cnode_port}"),
                "--data",
                tmp_dir.join("cnode-1.redb").to_str().unwrap(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn cnode"),
    );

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

    for i in 1..=3u64 {
        let port = free_udp_port();
        procs.0.push(
            Command::new(&snode_bin)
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
                .expect("spawn snode"),
        );
    }

    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(map) = cnode_client.get_map(0) {
            if map.nodes.len() == 3 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "not all 3 snodes registered");
        thread::sleep(Duration::from_millis(100));
    }

    // Spawn lfsnode BEFORE pool 1 exists so its cached startup ClusterMap lacks pool 1.
    let bind: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let mut lfs = LfsServer::spawn(LfsConfig::new(1, anchor.clone(), bind).with_lanes(2))
        .expect("spawn 2-lane lfsnode");
    let lane0 = lfs.lane_addrs()[0];

    let rep32 = ProtectionSpec::Replicate { n: 3, w: 2 };
    let policy: PoolPolicy = serde_json::from_value(serde_json::json!({
        "device_class": null,
        "failure_domain_level": "rack",
        "flush_policy": "Fsync",
        "default_protection": rep32,
        "allowed_protections": [rep32],
        "max_bytes": null,
        "domain_constraints": [],
        "is_meta": true
    }))
    .expect("construct PoolPolicy");
    cnode_client
        .create_pool(1, "fs-meta".to_string(), policy, 64)
        .expect("create pool 1");

    let coord = CnodeCoordClient::from_anchor(&anchor).expect("coord client");
    shard_table::init_fs_root(&coord, 1, 1).expect("init root shard");

    let sub_id = match call_fs(
        lane0,
        FsRequest::Mkdir {
            shard_id: 0,
            parent: 1,
            name: "late_sub".to_string(),
            meta: InodeMeta::new(0, 0, 0o755, now_ms()),
            settings: None,
            request_id: 0,
            client_id: 0,
        },
    )
    .expect("mkdir after late pool creation")
    {
        FsResponse::Mkdir(id) => id,
        other => panic!("unexpected response: {other:?}"),
    };
    assert!(sub_id > 1);

    match call_fs(
        lane0,
        FsRequest::SplitSubtree {
            shard_id: 0,
            parent: 1,
            name: "late_sub".to_string(),
            child_shard_id: 1,
        },
    )
    .expect("split subtree after late pool creation")
    {
        FsResponse::SplitSubtree => {}
        other => panic!("unexpected response: {other:?}"),
    }

    lfs.stop();
    lfs.join();
    drop(procs);
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn background_lsm_compaction_preserves_manifest_version_without_not_owner() {
    let cluster = spawn_test_cluster("lsm_compact_manifest_version");

    let bind: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let mut lfs = LfsServer::spawn(LfsConfig::new(1, cluster.anchor.clone(), bind).with_lanes(2))
        .expect("spawn 2-lane lfsnode");
    let lane0 = lfs.lane_addrs()[0];
    let lane1 = lfs.lane_addrs()[1];

    let sub_id = match call_fs(
        lane0,
        FsRequest::Mkdir {
            shard_id: 0,
            parent: 1,
            name: "compact_sub".to_string(),
            meta: InodeMeta::new(0, 0, 0o755, now_ms()),
            settings: None,
            request_id: 0,
            client_id: 0,
        },
    )
    .expect("mkdir /compact_sub")
    {
        FsResponse::Mkdir(id) => id,
        other => panic!("unexpected response: {other:?}"),
    };

    match call_fs(
        lane0,
        FsRequest::SplitSubtree {
            shard_id: 0,
            parent: 1,
            name: "compact_sub".to_string(),
            child_shard_id: 1,
        },
    )
    .expect("split /compact_sub -> shard 1")
    {
        FsResponse::SplitSubtree => {}
        other => panic!("unexpected response: {other:?}"),
    }

    let mut created_s0 = Vec::with_capacity(1500);
    let mut created_s1 = Vec::with_capacity(1500);
    for i in 0..1500u64 {
        let now = now_ms();
        let id0 = match call_fs(
            lane0,
            FsRequest::Create {
                shard_id: 0,
                parent: 1,
                name: format!("c0_{i}"),
                meta: InodeMeta::new(0, 0, 0o644, now),
                now_ms: now,
                request_id: 0,
                client_id: 0,
            },
        ) {
            Ok(FsResponse::Create(id)) => id,
            other => panic!("shard 0 create i={i} failed: {other:?}"),
        };
        created_s0.push(id0);

        let id1 = match call_fs(
            lane1,
            FsRequest::Create {
                shard_id: 1,
                parent: sub_id,
                name: format!("c1_{i}"),
                meta: InodeMeta::new(0, 0, 0o644, now),
                now_ms: now,
                request_id: 0,
                client_id: 0,
            },
        ) {
            Ok(FsResponse::Create(id)) => id,
            other => panic!("shard 1 create i={i} failed: {other:?}"),
        };
        created_s1.push(id1);
    }

    for &id in [created_s0[0], created_s0[750], created_s0[1499]].iter() {
        match call_fs(
            lane0,
            FsRequest::Stat {
                shard_id: 0,
                inode: id,
            },
        )
        .expect("stat shard 0 file after compaction")
        {
            FsResponse::Stat(ino) => assert_eq!(ino.id, id),
            other => panic!("unexpected stat response: {other:?}"),
        }
    }
    for &id in [created_s1[0], created_s1[750], created_s1[1499]].iter() {
        match call_fs(
            lane1,
            FsRequest::Stat {
                shard_id: 1,
                inode: id,
            },
        )
        .expect("stat shard 1 file after compaction")
        {
            FsResponse::Stat(ino) => assert_eq!(ino.id, id),
            other => panic!("unexpected stat response: {other:?}"),
        }
    }

    lfs.stop();
    lfs.join();
    cluster.shutdown();
}

#[test]
fn oversized_create_reflink_and_replace_extents_return_error_without_hang() {
    let cluster = spawn_test_cluster("oversized_wal_mutation");

    let bind: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
    let mut lfs = LfsServer::spawn(LfsConfig::new(1, cluster.anchor.clone(), bind).with_lanes(1))
        .expect("spawn lfsnode");
    let lane0 = lfs.lane_addrs()[0];

    let now = now_ms();
    let huge_extents: Vec<lfsnode::FileExtent> = (0..30_000u64)
        .map(|i| lfsnode::FileExtent {
            file_offset: i * 4096,
            len: 4096,
            pool_id: 2,
            chunk_id: 5000 + i as u128,
            chunk_offset: 0,
            protection: lfsnode::FsProtectionSpec::default_r3(),
            sealed: true,
            shared: true,
        })
        .collect();

    let res = call_fs(
        lane0,
        FsRequest::CreateReflink {
            shard_id: 0,
            parent: 1,
            name: "too_big".to_string(),
            meta: InodeMeta::new(0, 0, 0o644, now),
            extents: huge_extents.clone(),
            now_ms: now,
            request_id: 1,
            client_id: 1,
        },
    );
    assert!(
        res.is_err(),
        "oversized CreateReflink must return an error, got {res:?}"
    );

    // Server must remain healthy and serve normal mutations immediately after.
    let fid = match call_fs(
        lane0,
        FsRequest::Create {
            shard_id: 0,
            parent: 1,
            name: "healthy".to_string(),
            meta: InodeMeta::new(0, 0, 0o644, now),
            now_ms: now,
            request_id: 2,
            client_id: 1,
        },
    )
    .expect("create after oversized CreateReflink")
    {
        FsResponse::Create(id) => id,
        other => panic!("unexpected response: {other:?}"),
    };

    let res_replace = call_fs(
        lane0,
        FsRequest::ReplaceExtents {
            shard_id: 0,
            inode: fid,
            expected_extents_len: 0,
            new_extents: huge_extents,
            now_ms: now,
            request_id: 3,
            client_id: 1,
        },
    );
    assert!(
        res_replace.is_err(),
        "oversized ReplaceExtents must return an error, got {res_replace:?}"
    );

    match call_fs(
        lane0,
        FsRequest::Stat {
            shard_id: 0,
            inode: fid,
        },
    )
    .expect("stat after oversized ReplaceExtents")
    {
        FsResponse::Stat(ino) => assert_eq!(ino.id, fid),
        other => panic!("unexpected stat response: {other:?}"),
    }

    lfs.stop();
    lfs.join();
    cluster.shutdown();
}
