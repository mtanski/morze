//! End-to-end tests for `LfsFsBackend`, `LfsShardStorage`, `ShardZero`, and
//! `LaneLfsBridge` against real in-process `cnode` + `ExtentFs` `snode` + `lfsnode`.

use std::net::{SocketAddr, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode::wire::{Anchor, AnchorPeer};
use cnode_server::node::{CnodeConfig, CnodeHandle, CnodeServer};
use diskio::{format_extent_store, DeviceClass, ExtentFormatConfig, FlushPolicy};
use lfsnode_server::server::{LfsConfig, LfsHandle, LfsServer};
use morze_cnode_client::CnodeClient;
use morze_fs_client::FsClient;
use morze_lsm::{LsmConfig, LsmEngine, LsmManifest};
use morzedb_dbnode::{
    now_ms, DbFsBackend, LaneLfsBridge, LfsFsBackend, LfsShardStorage, ShardZero,
    WalAppendCompletion,
};
use morzedb_turso_lsm::{
    drive_get_cf, encode_batch, LaneRowEngine, WalBatch, WalOp, WalSink, RESP_EXEC,
};
use reactor::LaneCell;
use turso_core::StepResult;
use turso_core::{Database, DatabaseOpts, MemoryIO, OpenOptions, SqliteDialect, Value};

static NEXT_CLUSTER_ID: AtomicU64 = AtomicU64::new(1);

struct ChildGuard(Vec<Child>);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        for child in &mut self.0 {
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
    let repo_root = manifest_dir
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .parent()
        .unwrap();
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
            unit_count: 128,
            shard_meta_len: 512 * 1024,
        },
    )
    .expect("format MZEX image");
}

struct TestCluster {
    tmp_dir: PathBuf,
    anchor: Anchor,
    cnode_handle: Option<CnodeHandle>,
    cnode_client: CnodeClient,
    _snodes: ChildGuard,
    lfs_handles: Vec<Option<LfsHandle>>,
}

impl TestCluster {
    fn spawn(tag: &str) -> Self {
        let snode_bin = bin_path("snode");
        assert!(
            snode_bin.exists(),
            "build snode binary first: {}",
            snode_bin.display()
        );
        let seq = NEXT_CLUSTER_ID.fetch_add(1, Ordering::Relaxed);
        let tmp_dir = std::env::temp_dir().join(format!(
            "morzedb_lfs_{tag}_{}_{}_{}",
            std::process::id(),
            seq,
            now_ms()
        ));
        let _ = std::fs::remove_dir_all(&tmp_dir);
        std::fs::create_dir_all(&tmp_dir).expect("create tmp dir");

        let cnode_port = free_udp_port();
        let anchor = Anchor {
            cluster_uuid: 0xDB04_0000_0000_0000_u128 | (seq as u128),
            peers: vec![AnchorPeer {
                id: 1,
                addr: format!("127.0.0.1:{cnode_port}"),
                raft_secret: None,
            }],
            auth_token: None,
            raft_token: None,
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
        .expect("spawn cnode");

        let mut cnode_client = CnodeClient::from_anchor(&anchor).expect("cnode client");
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(st) = cnode_client.status() {
                if st.leader_id != 0 {
                    break;
                }
            }
            assert!(Instant::now() < deadline, "cnode leader timeout");
            std::thread::sleep(Duration::from_millis(50));
        }

        let mut children = Vec::new();
        for i in 1..=3u64 {
            let img_path = tmp_dir.join(format!("snode-{i}.mzex"));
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
                    &i.to_string(),
                    "--rack",
                    &format!("rack-{i}"),
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn snode");
            children.push(child);
        }

        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Ok(map) = cnode_client.get_map(0) {
                if map.nodes.len() == 3 {
                    break;
                }
            }
            assert!(Instant::now() < deadline, "snodes failed to register");
            std::thread::sleep(Duration::from_millis(100));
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
            .create_pool(1, "db-pool".to_string(), policy, 64)
            .expect("create pool 1");

        let lfs_addr: SocketAddr = format!("127.0.0.1:{}", free_udp_port()).parse().unwrap();
        let mut lfs_cfg = LfsConfig::new(1, anchor.clone(), lfs_addr);
        lfs_cfg.lease_ttl_ms = 10_000;
        let lfs_handle = LfsServer::spawn(lfs_cfg).expect("spawn lfsnode");

        let mut fs = FsClient::from_anchor(&anchor).expect("fs client");
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(nodes) = fs.discover_nodes() {
                if !nodes.is_empty() {
                    break;
                }
            }
            assert!(Instant::now() < deadline, "lfsnode failed to register");
            std::thread::sleep(Duration::from_millis(50));
        }
        fs.init_root(1).expect("init_root");

        Self {
            tmp_dir,
            anchor,
            cnode_handle: Some(cnode_handle),
            cnode_client,
            _snodes: ChildGuard(children),
            lfs_handles: vec![Some(lfs_handle)],
        }
    }
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        for slot in &mut self.lfs_handles {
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

struct StorageWalSink {
    storage: Arc<LaneCell<LfsShardStorage>>,
    shard_id: u64,
}

impl WalSink for StorageWalSink {
    fn append(&self, frame: &[u8]) -> Result<(), String> {
        self.storage
            .with_mut(|s| s.wal_append_batch(self.shard_id, frame))
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
}

fn test_lsm_config() -> LsmConfig {
    let mut cfg = LsmConfig::default();
    cfg.num_levels = 4;
    cfg.block_size = 512;
    cfg.l0_compaction_trigger = 2;
    cfg.level_size_base_bytes = 64 * 1024;
    cfg.target_sst_bytes = 8 * 1024;
    cfg.max_cached_bytes = 1024 * 1024;
    cfg.max_meta_cache_bytes = 1024 * 1024;
    cfg
}

fn int_val(v: &Value) -> i64 {
    match v {
        Value::Numeric(turso_core::Numeric::Integer(i)) => *i,
        other => panic!("expected int, got {other:?}"),
    }
}

#[test]
fn e2e_lfs_shard_storage_split_and_lane_bridge() {
    let mut cluster = TestCluster::spawn("storage");
    let backend = Arc::new(LfsFsBackend::from_anchor(cluster.anchor.clone()).expect("lfs backend"));
    let storage = Arc::new(LaneCell::new(LfsShardStorage::new(
        "tenant1",
        backend.clone(),
        test_lsm_config(),
        4 * 1024,
        16,
    )));

    let parent = 1u64;
    let left = 2u64;
    let right = 3u64;

    // 1. Write SQL rows via LaneRowEngine -> WAL append -> flush -> manifest CAS -> WAL trim.
    let sst_store = Arc::new(storage.with(|s| s.sst_store(parent)));
    let wal_sink = Arc::new(StorageWalSink {
        storage: Arc::clone(&storage),
        shard_id: parent,
    });
    // SAFETY: test runs strictly on a single thread.
    let row_engine = Arc::new(unsafe {
        LaneRowEngine::new(test_lsm_config(), sst_store, wal_sink)
    });
    row_engine.set_auto_register_bindings(true);
    let io = Arc::new(MemoryIO::new());
    let opts = OpenOptions::new(Arc::new(SqliteDialect)).db_opts(DatabaseOpts::default());
    let db = Database::open_with_row_engine(io, ":memory:", opts, row_engine.clone())
        .expect("open db");
    let conn = db.connect().expect("connect");
    row_engine.set_pager(conn.get_pager());

    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL);")
        .expect("create table");
    conn.execute(
        "INSERT INTO items VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma'), (4, 'delta');",
    )
    .expect("insert rows");

    let segs_before = storage.with(|s| s.wal_list_segments(parent)).expect("list wal");
    assert!(!segs_before.is_empty());
    let last_seg = segs_before.last().unwrap().seg_seq;
    let tx_seq = row_engine.next_tx_seq().unwrap().saturating_sub(1);

    let flush = row_engine
        .with_lsm_mut(|lsm| {
            storage.with_mut(|s| {
                s.flush_memtable_and_commit(
                    parent,
                    lsm,
                    &[0],
                    last_seg,
                    tx_seq,
                    Vec::new(),
                    None,
                    None,
                )
            })
        })
        .unwrap()
        .expect("flush parent");
    assert_eq!(flush.pointer.manifest_gen, 1);

    let trim_same = storage
        .with_mut(|s| s.trim_obsolete_wal_segments(parent, flush.pointer.flushed_wal_seg))
        .expect("trim wal at flushed_wal_seg");
    // Active segment == flushed_wal_seg must be retained until a later segment is flushed.
    let kept = storage.with(|s| s.wal_list_segments(parent)).unwrap();
    assert!(kept.iter().any(|s| s.seg_seq == flush.pointer.flushed_wal_seg));
    assert!(trim_same.trimmed_segments.iter().all(|&s| s < flush.pointer.flushed_wal_seg));

    let trim_past = storage
        .with_mut(|s| s.trim_obsolete_wal_segments(parent, flush.pointer.flushed_wal_seg + 1))
        .expect("trim wal past flushed_wal_seg");
    assert!(trim_past.trimmed_segments.contains(&last_seg));
    assert!(storage.with(|s| s.wal_list_segments(parent)).unwrap().is_empty());

    // Compact parent (adds a second SST first so compaction runs).
    row_engine
        .with_lsm_mut(|lsm| {
            lsm.put(b"zz_extra".to_vec(), b"extra".to_vec(), tx_seq + 1);
            storage.with_mut(|s| {
                s.flush_memtable_and_commit(
                    parent,
                    lsm,
                    &[0],
                    last_seg,
                    tx_seq + 1,
                    Vec::new(),
                    Some(flush.pointer),
                    None,
                )
            })
        })
        .unwrap()
        .expect("second flush");
    let (pptr, _) = storage.with_mut(|s| s.load_manifest(parent)).unwrap().unwrap();
    let (_rep, obs_paths) = row_engine
        .with_lsm_mut(|lsm| {
            storage.with_mut(|s| s.run_compaction_cf(parent, lsm, 0, true, Vec::new(), pptr, None))
        })
        .unwrap()
        .expect("compact parent")
        .expect("compaction job ran");
    for obs in obs_paths {
        let _ = backend.unlink_and_gc(&obs);
    }

    // Extract a real key inside the parent manifest for splitting.
    let (pptr2, pmf2) = storage.with_mut(|s| s.load_manifest(parent)).unwrap().unwrap();
    let p_manifest = LsmManifest::decode(&pmf2.lsm_manifest_bytes).unwrap();
    let first_meta = p_manifest.iter_all_ssts().next().expect("parent sst");
    let mut split_key = first_meta.min_key.clone();
    split_key.push(0x80);

    // Zero-copy reflink split (P -> L, R), then unlink P.
    let _split = storage
        .with_mut(|s| {
            s.split_shard_files(
                parent,
                left,
                right,
                &p_manifest,
                &split_key,
                pptr2.flushed_wal_seg,
                pptr2.flushed_tx_seq,
                Vec::new(),
                Vec::new(),
                None,
            )
        })
        .expect("split shard files");
    for m in p_manifest.iter_all_ssts() {
        let fid = morzedb_dbnode::SstFileId::from_u128(m.chunk_id_128());
        let p = morzedb_dbnode::shard_sst_path("tenant1", parent, fid);
        let _ = backend.unlink_and_gc(&p);
    }
    let _ = backend.unlink_and_gc(&morzedb_dbnode::shard_manifest_path(
        "tenant1",
        parent,
        pptr2.manifest_gen,
    ));

    // Persist ShardZero and reopen from LFS/cnode.
    let mut s0 = ShardZero::new("tenant1");
    let g = s0
        .register_table_group("items", "range", "CREATE TABLE items (id INT)", now_ms())
        .expect("register group");
    s0.create_shard(parent, g.group_id, vec![], vec![], 1, "127.0.0.1:9400".into(), 0, 1)
        .expect("create parent");
    let _ = s0
        .apply_split(parent, left, right, split_key, 1, 1)
        .expect("apply split");
    let (_ptr, _sup) = s0
        .save_snapshot_durable(backend.as_ref(), None)
        .expect("save shard0");
    let s0_reopened = ShardZero::load_or_new("tenant1", backend.as_ref()).expect("reload shard0");
    assert!(s0_reopened.get_shard(left).is_some());
    assert!(s0_reopened.get_shard(right).is_some());

    // Snapshot R and verify all split children load cleanly.
    let snap_files = storage.with(|s| s.snapshot_shard(right, "s1")).expect("snapshot right");
    assert!(snap_files >= 1);

    // Verify cold read on right shard sees zz_extra.
    let (_, rmf) = storage.with_mut(|s| s.load_manifest(right)).unwrap().unwrap();
    let mut eng_r = LsmEngine::open(
        test_lsm_config(),
        LsmManifest::decode(&rmf.lsm_manifest_bytes).unwrap(),
    );
    let r_store = storage.with(|s| s.sst_store(right));
    assert_eq!(
        drive_get_cf(&mut eng_r, 0, b"zz_extra", &r_store).unwrap(),
        Some(b"extra".to_vec())
    );

    // 2. Non-blocking LaneLfsBridge: cold LaneRowEngine reads real LFS SST via
    //    StepResult::IO AND appends WAL frames non-blockingly on a shared laneio::Ring.
    let map = cluster.cnode_client.get_map(0).expect("get_map");
    let ring = Arc::new(laneio::Ring::new(512, 2048).expect("create ring"));
    let mut bridge = LaneLfsBridge::on_ring("tenant1", &cluster.anchor, map, ring, 4096, 8)
        .expect("LaneLfsBridge::on_ring")
        .with_timeout_ms(5_000);

    // Reopen SQL rows on a dedicated fresh shard backed by LaneLfsBridge.
    let bridge_shard = 4u64;
    let bridge_io = bridge.async_sst_io(bridge_shard);
    // SAFETY: test runs strictly on a single thread.
    let b_engine = Arc::new(unsafe {
        LaneRowEngine::new(
            test_lsm_config(),
            Arc::new(storage.with(|s| s.sst_store(bridge_shard))),
            Arc::new(StorageWalSink {
                storage: Arc::clone(&storage),
                shard_id: bridge_shard,
            }),
        )
        .with_async_io(bridge_io)
    });
    b_engine.set_auto_register_bindings(true);
    let b_memio = Arc::new(MemoryIO::new());
    let b_opts = OpenOptions::new(Arc::new(SqliteDialect)).db_opts(DatabaseOpts::default());
    let b_db = Database::open_with_row_engine(b_memio, ":memory:", b_opts, b_engine.clone())
        .expect("open bridge db");
    let b_conn = b_db.connect().expect("bridge connect");
    b_engine.set_pager(b_conn.get_pager());
    b_conn
        .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val INTEGER);")
        .expect("create t");
    b_conn
        .execute("INSERT INTO t VALUES (1, 100), (2, 200);")
        .expect("insert t");
    b_engine
        .with_lsm_mut(|lsm| {
            storage.with_mut(|s| {
                s.flush_memtable_and_commit(
                    bridge_shard,
                    lsm,
                    &[0],
                    0,
                    2,
                    Vec::new(),
                    None,
                    None,
                )
            })
        })
        .unwrap()
        .expect("flush bridge shard");

    // Drop caches by reopening manifest on a fresh LaneRowEngine with async_io.
    let (_, bmf) = storage.with_mut(|s| s.load_manifest(bridge_shard)).unwrap().unwrap();
    // SAFETY: test runs strictly on a single thread.
    let cold_b = Arc::new(unsafe {
        LaneRowEngine::new(
            test_lsm_config(),
            Arc::new(storage.with(|s| s.sst_store(bridge_shard))),
            Arc::new(StorageWalSink {
                storage: Arc::clone(&storage),
                shard_id: bridge_shard,
            }),
        )
        .with_async_io(bridge.async_sst_io(bridge_shard))
    });
    cold_b.set_auto_register_bindings(true);
    let cold_io = Arc::new(MemoryIO::new());
    let cold_opts = OpenOptions::new(Arc::new(SqliteDialect)).db_opts(DatabaseOpts::default());
    let cold_db = Database::open_with_row_engine(cold_io, ":memory:", cold_opts, cold_b.clone())
        .expect("open cold db");
    let cold_conn = cold_db.connect().expect("cold connect");
    cold_b.set_pager(cold_conn.get_pager());
    cold_conn
        .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val INTEGER);")
        .expect("recreate schema");
    cold_b
        .install_manifest(LsmManifest::decode(&bmf.lsm_manifest_bytes).unwrap())
        .expect("install cold manifest");

    // Drive cold SELECT step-by-step while LaneLfsBridge services StepResult::IO!
    let mut stmt = cold_conn
        .prepare("SELECT id, val FROM t ORDER BY id ASC;")
        .expect("prepare select");
    let mut saw_io = false;
    let mut rows = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        match stmt.step().expect("stmt step") {
            StepResult::IO => {
                saw_io = true;
                bridge.drive_once(now_ms());
                std::thread::yield_now();
            }
            StepResult::Row => {
                let row = stmt.row().expect("row");
                rows.push((int_val(row.get_value(0)), int_val(row.get_value(1))));
            }
            StepResult::Done => break,
            other => panic!("unexpected step result: {other:?}"),
        }
        assert!(Instant::now() < deadline, "timed out driving cold async SQL read");
    }
    assert!(saw_io, "expected cold SQL read to yield IOResult::IO via LaneAsyncSstIo");
    assert_eq!(rows, vec![(1, 100), (2, 200)]);

    // Submit a non-blocking WAL append through LaneLfsBridge and verify completion.
    let wal_frame = encode_batch(&WalBatch {
        flags: 0,
        response_kind: RESP_EXEC,
        client_instance_id: 9,
        request_id: 1,
        tx_seq: 3,
        rows_affected: 1,
        ops: vec![WalOp::Put {
            cf_id: 0,
            key: b"wal_k".to_vec(),
            val: b"wal_v".to_vec(),
        }],
    })
    .expect("encode wal frame");
    let op_id = bridge
        .submit_wal_append(bridge_shard, &wal_frame, now_ms())
        .expect("submit wal append");
    // Reject segment reset while an append is active on the shard.
    assert!(bridge.set_wal_seg_seq(bridge_shard, 9).is_err());
    let mut wal_done: Vec<WalAppendCompletion> = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(15);
    while wal_done.is_empty() {
        bridge.drive_once(now_ms());
        bridge.poll_wal_completions_into(&mut wal_done);
        if wal_done.is_empty() {
            assert!(Instant::now() < deadline, "timed out waiting for async WAL append");
            std::thread::yield_now();
        }
    }
    assert_eq!(wal_done.len(), 1);
    assert_eq!(wal_done[0].op_id, op_id);
    assert!(wal_done[0].result.is_ok(), "WAL append failed: {:?}", wal_done[0].result);

    // Poisoning check: a failed append on a shard with a missing/invalid tenant
    // directory must poison subsequent appends rather than committing out of order.
    let map2 = cluster.cnode_client.get_map(0).expect("get_map 2");
    let ring2 = Arc::new(laneio::Ring::new(256, 1024).expect("create ring 2"));
    let mut bad_bridge =
        LaneLfsBridge::on_ring("t_bad", &cluster.anchor, map2, ring2, 4096, 8)
            .expect("bad bridge")
            .with_timeout_ms(200);
    // Pre-create a regular file at the WAL dir path so ensure_parent_dirs/create fails.
    backend
        .mkdir_p("/morzedb/t_bad/shards/0000000000000009")
        .expect("mkdir shard 9");
    backend
        .put_file("/morzedb/t_bad/shards/0000000000000009/wal", b"not-a-dir")
        .expect("place blocker file");
    let _p1 = bad_bridge
        .submit_wal_append(9, &wal_frame, now_ms())
        .expect("queue append 1");
    let _p2 = bad_bridge
        .submit_wal_append(9, &wal_frame, now_ms())
        .expect("queue append 2");
    let mut bad_done: Vec<WalAppendCompletion> = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    while bad_done.len() < 2 {
        bad_bridge.drive_once(now_ms());
        bad_bridge.poll_wal_completions_into(&mut bad_done);
        if bad_done.len() < 2 {
            assert!(Instant::now() < deadline, "timed out waiting for poisoned WAL failures");
            std::thread::yield_now();
        }
    }
    assert!(bad_done[0].result.is_err(), "first append should fail");
    assert!(bad_done[1].result.is_err(), "second append must be aborted after first fails");
    assert!(
        bad_bridge.submit_wal_append(9, &wal_frame, now_ms()).is_err(),
        "subsequent appends must fail while shard WAL is poisoned"
    );
}
