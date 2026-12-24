//! End-to-end distributed filesystem tests against real `ExtentFs` (`snode --device`) processes.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use cnode::map::ProtectionSpec;
use common::TestCluster;
use lfsnode_server::model::{CompressionMode, DirSettings, FsProtectionSpec, ShardState};
use lfsnode_server::{check_cluster, CnodeCoordClient, SnodeShardStore};
use morze_fs_client::{FsClientError, FsClientPool, PENDING_GC_PREFIX};

fn rep32() -> ProtectionSpec {
    ProtectionSpec::Replicate { n: 3, w: 2 }
}

#[test]
fn e2e_fs_crud_links_reflinks_split_merge_and_abort_rollback() {
    let mut c = TestCluster::spawn("lifecycle", 3, 2, 10_000, vec![rep32()]);
    c.fs.init_root(1).expect("init_root");

    // 1. Directories, settings inheritance (compression metadata), and file CRUD.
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

    c.fs.mkdir("/data/sub", None).expect("mkdir /data/sub");
    let inherited = c
        .fs
        .get_dir_settings("/data/sub")
        .expect("get_dir_settings /data/sub");
    assert_eq!(inherited.pool_id, Some(1));
    assert_eq!(inherited.compression, CompressionMode::Lz4);

    c.fs.create("/data/sub/hello.txt", None)
        .expect("create /data/sub/hello.txt");
    let p1 = b"hello morze ";
    let p2 = b"distributed fs!";
    assert_eq!(
        c.fs.write_append("/data/sub/hello.txt", p1).unwrap(),
        p1.len() as u64
    );
    assert_eq!(
        c.fs.write_append("/data/sub/hello.txt", p2).unwrap(),
        (p1.len() + p2.len()) as u64
    );
    let expected = [p1.as_slice(), p2.as_slice()].concat();
    assert_eq!(c.fs.read_file("/data/sub/hello.txt").unwrap(), expected);
    assert_eq!(c.fs.read_range("/data/sub/hello.txt", 6, 5).unwrap(), b"morze");
    c.fs.seal_file("/data/sub/hello.txt").expect("seal_file");

    c.fs.set_perms("/data/sub/hello.txt", 1000, 1000, 0o600)
        .expect("set_perms");
    let st = c.fs.stat("/data/sub/hello.txt").expect("stat");
    assert_eq!(st.meta.uid, 1000);
    assert_eq!(st.meta.gid, 1000);
    assert_eq!(st.meta.mode, 0o600);

    // 2. Hardlink: shared inode, nlink increments, surviving unlink of original.
    c.fs.link("/data/sub/hello.txt", "/data/sub/hard.txt")
        .expect("hardlink");
    assert_eq!(c.fs.stat("/data/sub/hello.txt").unwrap().nlink, 2);
    assert_eq!(c.fs.stat("/data/sub/hard.txt").unwrap().nlink, 2);
    assert_eq!(c.fs.read_file("/data/sub/hard.txt").unwrap(), expected);

    // 3. Reflink: full + partial range copy sharing extents without copying data.
    c.fs.reflink("/data/sub/hello.txt", "/data/sub/ref-full.txt", 0, None)
        .expect("full reflink");
    c.fs.reflink("/data/sub/hello.txt", "/data/sub/ref-slice.txt", 6, Some(5))
        .expect("slice reflink");
    assert_eq!(c.fs.read_file("/data/sub/ref-full.txt").unwrap(), expected);
    assert_eq!(c.fs.read_file("/data/sub/ref-slice.txt").unwrap(), b"morze");

    // Rename and readdir.
    c.fs.rename("/data/sub/ref-slice.txt", "/data/sub/ref-moved.txt")
        .expect("rename");
    let entries = c.fs.readdir("/data/sub").expect("readdir /data/sub");
    let names: Vec<&str> = entries.iter().map(|(n, _)| n.as_str()).collect();
    assert!(names.contains(&"hello.txt"));
    assert!(names.contains(&"hard.txt"));
    assert!(names.contains(&"ref-full.txt"));
    assert!(names.contains(&"ref-moved.txt"));
    assert!(!names.contains(&"ref-slice.txt"));

    // Unlink original; hardlink and reflinks must still read cleanly.
    c.fs.unlink("/data/sub/hello.txt").expect("unlink original");
    assert_eq!(c.fs.read_file("/data/sub/hard.txt").unwrap(), expected);
    assert_eq!(c.fs.read_file("/data/sub/ref-full.txt").unwrap(), expected);
    assert_eq!(c.fs.read_file("/data/sub/ref-moved.txt").unwrap(), b"morze");

    // 4. Split /data/sub into shard 2 and verify cross-delegation reads.
    c.fs.split_dir("/data/sub", 2).expect("split_dir /data/sub");
    let shards = c.fs.list_shards().expect("list_shards");
    assert!(shards.iter().any(|s| s.shard_id == 2));
    assert_eq!(c.fs.read_file("/data/sub/hard.txt").unwrap(), expected);

    // 5. Force CompleteMerge failure (wrong delegation name) and verify AbortMerge
    //    rolls child shard 2 back to Active (not stranded frozen!).
    let merge_err = c
        .fs
        .merge_shard("/data", "wrong-name", 2)
        .expect_err("merge with wrong delegation name must fail");
    assert!(
        merge_err.to_string().contains("rolled back via AbortMerge"),
        "expected AbortMerge rollback note, got: {merge_err}"
    );
    let shards_after_abort = c.fs.list_shards().expect("list_shards after abort");
    let shard2 = shards_after_abort
        .iter()
        .find(|s| s.shard_id == 2)
        .expect("shard 2 must still exist");
    assert_eq!(
        shard2.state,
        ShardState::Active,
        "child shard 2 must be restored to Active after AbortMerge"
    );
    // Child shard must immediately accept new mutations (not frozen).
    c.fs.create("/data/sub/after-abort.txt", None)
        .expect("create inside child shard after AbortMerge");
    c.fs.write_append("/data/sub/after-abort.txt", b"unfrozen-ok")
        .expect("write inside child shard after AbortMerge");
    assert_eq!(
        c.fs.read_file("/data/sub/after-abort.txt").unwrap(),
        b"unfrozen-ok"
    );

    // 6. Clean merge back into /data/sub and verify fsck.
    c.fs.merge_shard("/data", "sub", 2).expect("merge_shard");
    assert_eq!(c.fs.read_file("/data/sub/hard.txt").unwrap(), expected);
    assert_eq!(
        c.fs.read_file("/data/sub/after-abort.txt").unwrap(),
        b"unfrozen-ok"
    );

    let coord = CnodeCoordClient::from_anchor(&c.anchor).expect("coord client");
    let store = SnodeShardStore::from_anchor(&c.anchor).expect("shard store");
    let report = check_cluster(&coord, &store);
    assert!(report.is_clean(), "fsck reported issues: {report:?}");
}

#[test]
fn e2e_lock_and_immediate_unlock_via_release_lease() {
    let mut c = TestCluster::spawn("locks", 3, 1, 10_000, vec![rep32()]);
    c.fs.init_root(1).expect("init_root");
    c.fs.create("/locked.txt", None).expect("create");

    // Owner 101 acquires a 60s advisory lock.
    let epoch1 = c
        .fs
        .lock_file("/locked.txt", 101, 60_000)
        .expect("owner 101 acquires lock");
    assert!(epoch1 > 0);

    // Owner 202 cannot steal the lock while held.
    assert!(
        c.fs.lock_file("/locked.txt", 202, 60_000).is_err(),
        "owner 202 must fail to acquire lock held by 101"
    );

    // Wrong owner and stale epoch cannot release owner 101's lock.
    assert!(c.fs.unlock_file("/locked.txt", 202, epoch1).is_err());
    assert!(c.fs.unlock_file("/locked.txt", 101, epoch1 + 99).is_err());

    // Owner 101 releases via ReleaseLease; owner 202 acquires immediately (no TTL wait).
    c.fs.unlock_file("/locked.txt", 101, epoch1)
        .expect("owner 101 unlocks via ReleaseLease");
    let epoch2 = c
        .fs
        .lock_file("/locked.txt", 202, 60_000)
        .expect("owner 202 acquires lock immediately after ReleaseLease");
    assert!(epoch2 >= epoch1);

    c.fs.unlock_file("/locked.txt", 202, epoch2)
        .expect("owner 202 unlocks");
}

#[test]
fn e2e_resume_pending_gc_and_fsck_protection() {
    let mut c = TestCluster::spawn("pending-gc", 3, 1, 10_000, vec![rep32()]);
    c.fs.init_root(1).expect("init_root");
    c.fs.create("/live.bin", None).expect("create /live.bin");
    let live = b"live file remains untouched";
    c.fs.write_append("/live.bin", live)
        .expect("write /live.bin");

    // Strand one orphan chunk directly on snode and record it in fs/pending_gc/.
    let orphan_id: u128 = 0xDEAD_C0DE_0000_0001;
    let absent_id: u128 = 0xDEAD_C0DE_0000_0002;
    c.fs.snode_mut()
        .put_replicated(1, orphan_id, b"orphan-data", &rep32())
        .expect("put orphan");

    let orphan_json = serde_json::to_vec(&serde_json::json!({
        "pool_id": 1,
        "chunk_id": orphan_id,
        "protection": FsProtectionSpec::Replicate { n: 3, w: 2 },
    }))
    .unwrap();
    let absent_json = serde_json::to_vec(&serde_json::json!({
        "pool_id": 1,
        "chunk_id": absent_id,
        "protection": FsProtectionSpec::Replicate { n: 3, w: 2 },
    }))
    .unwrap();
    c.fs.put_kv(&format!("{PENDING_GC_PREFIX}1/{orphan_id:032x}"), &orphan_json)
        .expect("seed orphan pending_gc");
    c.fs.put_kv(&format!("{PENDING_GC_PREFIX}1/{absent_id:032x}"), &absent_json)
        .expect("seed absent pending_gc");

    // While listed in fs/pending_gc/, fsck decodes the entry and does NOT report it as leaked.
    let coord = CnodeCoordClient::from_anchor(&c.anchor).expect("coord client");
    let store = SnodeShardStore::from_anchor(&c.anchor).expect("shard store");
    let mid_report = check_cluster(&coord, &store);
    assert!(
        mid_report.is_clean(),
        "pending_gc chunk must be protected by fsck: {mid_report:?}"
    );

    // resume_pending_gc deletes the orphan, treats absent CODE_NOT_FOUND as success,
    // and clears both tombstones.
    let resumed = c.fs.resume_pending_gc().expect("resume_pending_gc");
    assert_eq!(resumed, 2);
    assert!(c.fs.snode_mut().get_replicated(1, orphan_id, &rep32()).is_err());

    let remaining = c.cnode_client.kv_list(PENDING_GC_PREFIX).expect("kv_list");
    assert!(
        remaining.is_empty(),
        "expected all pending_gc tombstones cleared, got {remaining:?}"
    );

    // Also verify unlink_and_gc leaves zero tombstones and clean fsck.
    c.fs.create("/temp.bin", None).expect("create /temp.bin");
    c.fs.write_append("/temp.bin", b"delete-me").expect("write");
    assert_eq!(c.fs.unlink_and_gc("/temp.bin").expect("unlink_and_gc"), 1);

    let after = check_cluster(&coord, &store);
    assert!(after.is_clean(), "expected clean fsck, got {after:?}");
    assert_eq!(c.fs.read_file("/live.bin").unwrap(), live);
}

#[test]
fn e2e_fsck_gc_reclaims_stranded_chunks() {
    use lfsnode_server::fsck::FsckIssue;
    use morze_snode_client::SnodeClient;

    let mut c = TestCluster::spawn("gc-leaked", 3, 1, 10_000, vec![rep32()]);
    c.fs.init_root(1).expect("init_root");
    c.fs.create("/keep.bin", None).expect("create /keep.bin");
    let live_payload = b"keep this live file intact across fsck gc!";
    c.fs.write_append("/keep.bin", live_payload)
        .expect("write_append /keep.bin");

    let mut snode = SnodeClient::from_anchor(&c.anchor).expect("snode client");
    snode.refresh_map().expect("refresh map");
    let orphan_chunk_id: u128 = 0xDEAD_BEEF_0000_0001;
    let acked = snode
        .put_replicated(1, orphan_chunk_id, b"stranded orphan payload", &rep32())
        .expect("put_replicated orphan");
    assert!(acked >= 2);

    let coord = CnodeCoordClient::from_anchor(&c.anchor).expect("coord client");
    let store = SnodeShardStore::from_anchor(&c.anchor).expect("shard store");
    let first_report = check_cluster(&coord, &store);
    let leaked: Vec<(u32, u128)> = first_report
        .issues
        .iter()
        .filter_map(|issue| match *issue {
            FsckIssue::LeakedDataChunk { pool_id, chunk_id }
            | FsckIssue::LeakedMetaChunk { pool_id, chunk_id } => Some((pool_id, chunk_id)),
            _ => None,
        })
        .collect();
    assert!(
        leaked.contains(&(1, orphan_chunk_id)),
        "expected orphan in report: {first_report:?}"
    );

    std::thread::sleep(Duration::from_millis(50));
    let second_report = check_cluster(&coord, &store);
    let confirmed: Vec<(u32, u128)> = second_report
        .issues
        .iter()
        .filter_map(|issue| match *issue {
            FsckIssue::LeakedDataChunk { pool_id, chunk_id }
            | FsckIssue::LeakedMetaChunk { pool_id, chunk_id } => Some((pool_id, chunk_id)),
            _ => None,
        })
        .filter(|pair| leaked.contains(pair))
        .collect();
    let map = c.cnode_client.get_map(0).expect("get_map");
    let mut reclaimed = 0usize;
    for (pool_id, chunk_id) in confirmed {
        let prot = map.pools[&pool_id].policy.default_protection;
        snode
            .delete_protected(pool_id, chunk_id, &prot)
            .expect("delete confirmed leaked chunk");
        reclaimed += 1;
    }
    assert!(reclaimed >= 1);

    let after_report = check_cluster(&coord, &store);
    assert!(after_report.is_clean(), "expected clean fsck: {after_report:?}");
    assert_eq!(c.fs.read_file("/keep.bin").unwrap(), live_payload);
}

#[test]
fn e2e_fs_client_pool_concurrent_cached_reads() {
    let c = TestCluster::spawn("pool-cache", 3, 1, 10_000, vec![rep32()]);
    let pool = Arc::new(FsClientPool::from_anchor(c.anchor.clone(), 4));
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(nodes) = pool.with_client(|cl| cl.discover_nodes()) {
            if !nodes.is_empty() {
                break;
            }
        }
        assert!(Instant::now() < deadline, "lfsnode did not register");
        std::thread::sleep(Duration::from_millis(50));
    }
    pool.with_client(|cl| cl.init_root(1)).expect("init_root");

    let payload: Vec<u8> = (0..4096usize).map(|i| (i % 251) as u8).collect();
    assert_eq!(
        pool.put_file("/cached.bin", &payload, None).unwrap(),
        payload.len() as u64
    );
    assert_eq!(
        pool.read_range_cached("/cached.bin", 0, payload.len()).unwrap(),
        payload
    );

    let mut handles = Vec::new();
    for tid in 0..4usize {
        let pool_c = Arc::clone(&pool);
        let expected = payload.clone();
        handles.push(std::thread::spawn(move || {
            for iter in 0..8usize {
                let off = ((tid * 512 + iter * 137) % (expected.len() - 256)) as u64;
                let got = pool_c
                    .read_range_cached("/cached.bin", off, 256)
                    .expect("concurrent read_range_cached");
                assert_eq!(got, &expected[off as usize..off as usize + 256]);
            }
        }));
    }
    for h in handles {
        h.join().expect("reader thread panicked");
    }

    pool.unlink("/cached.bin").expect("unlink /cached.bin");
    match pool.read_range_cached("/cached.bin", 0, 16) {
        Err(FsClientError::NotFound(_)) => {}
        other => panic!("expected NotFound after unlink, got {other:?}"),
    }

    let updated = b"freshly replaced payload after unlink".to_vec();
    pool.put_file("/cached.bin", &updated, None).unwrap();
    assert_eq!(
        pool.read_range_cached("/cached.bin", 0, updated.len()).unwrap(),
        updated
    );
}
