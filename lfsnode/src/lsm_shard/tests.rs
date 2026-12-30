//! Unit tests for `LsmShard` split-batch inode allocation, dependent error
//! draining, oversized WAL record rejection, `ReplaceExtents` validation, and
//! bounded hot/clock eviction.

use std::collections::HashSet;

use cnode::{ChunkId, ClusterMap, PoolId};
use morze_log::{PreparedAppend, DEFAULT_MAX_RPC_BYTES};
use morze_snode_client::{AsyncSnodeClient, SnodeClientError};

use crate::lsm_shard::{BatchFlushOutcome, InFlightBatch, LsmShard, ReplyTarget};
use crate::lsm_store::{LsmMetadataStore, LsmStoreConfig};
use crate::model::{
    DirEntry, FileExtent, FsError, FsProtectionSpec, InodeKind, InodeMeta,
};
use crate::shard::tests::{MemStore, RealCoord};
use crate::shard::ShardEngine;
use crate::shard_table::{self, FsShardId, InodeId};
use crate::wire::{FsRequest, FsResponse, CODE_INVALID_ARG};

const META_POOL: PoolId = 1;
const DATA_POOL: PoolId = 2;

fn target(req_id: u64, shard_id: FsShardId) -> ReplyTarget {
    ReplyTarget {
        from_lane: None,
        peer_key: 1,
        request_id: req_id,
        client_req_id: req_id,
        shard_id,
    }
}

fn open_test_lsm_shard(
    coord: &RealCoord,
    store: &MemStore,
    max_cached_inodes: Option<usize>,
) -> LsmShard {
    shard_table::init_fs_root(coord, META_POOL, 1).unwrap();
    let engine = ShardEngine::open_from_store(0, 1, 60_000, 1_000, coord, store).unwrap();
    let mut cfg = LsmStoreConfig::new(0, META_POOL);
    cfg.memtable_flush_threshold = 4;
    let lsm = LsmMetadataStore::open_with_wal(cfg, coord, store).unwrap();
    LsmShard::new(engine)
        .with_lsm(lsm)
        .with_max_cached_inodes(max_cached_inodes)
}

fn make_in_flight(shard: &mut LsmShard, count: usize, lsn_end: u64) {
    let seg = shard
        .engine
        .log_writer
        .as_ref()
        .unwrap()
        .manifest()
        .segments
        .last()
        .unwrap();
    let pool_id = seg.pool_id;
    let chunk_id = seg.chunk_id;
    let expected_offset = shard.engine.active_wal_offset();
    let mutations: Vec<_> = shard.next_batch.drain(..count).collect();
    shard.pending_batch = Some(InFlightBatch {
        op_id: 1,
        mutations,
        prepared: PreparedAppend {
            pool_id,
            chunk_id,
            expected_offset,
            frame: Vec::new(),
            lsn: lsn_end,
        },
        retried: false,
    });
    shard.rebuild_overlay();
}

fn sealed_extent(file_offset: u64, len: u64, chunk_id: ChunkId, shared: bool) -> FileExtent {
    FileExtent {
        file_offset,
        len,
        pool_id: DATA_POOL,
        chunk_id,
        chunk_offset: 0,
        protection: FsProtectionSpec::default_r3(),
        sealed: true,
        shared,
    }
}

#[test]
fn split_batch_ok_preserves_unique_inode_ids() {
    let coord = RealCoord::new();
    let store = MemStore::default();
    let mut shard = open_test_lsm_shard(&coord, &store, None);
    let initial_next = shard.engine.next_inode;

    // Enqueue 4 mutations: mkdir "d", create "d/a", create "d/b", create "c".
    shard
        .enqueue_mutation(
            FsRequest::Mkdir {
                shard_id: 0,
                parent: 1,
                name: "d".into(),
                meta: InodeMeta::new(0, 0, 0o755, 10),
                settings: None,
                request_id: 1,
                client_id: 1,
            },
            target(1, 0),
            10,
        )
        .unwrap();
    let dir_id = match shard.next_batch[0].response {
        FsResponse::Mkdir(id) => id,
        _ => unreachable!(),
    };
    for (req_id, parent, name) in [(2, dir_id, "a"), (3, dir_id, "b"), (4, 1, "c")] {
        shard
            .enqueue_mutation(
                FsRequest::Create {
                    shard_id: 0,
                    parent,
                    name: name.into(),
                    meta: InodeMeta::new(0, 0, 0o644, 10),
                    now_ms: 10,
                    request_id: req_id,
                    client_id: 1,
                },
                target(req_id, 0),
                10,
            )
            .unwrap();
    }

    // Split batch: send first 2 mutations in flight, keep last 2 queued.
    make_in_flight(&mut shard, 2, 1);
    assert_eq!(shard.next_batch.len(), 2);
    assert_eq!(shard.virtual_next_inode, Some(initial_next + 4));

    // Complete first batch OK; rebuild_overlay must preserve virtual_next_inode
    // past the still-queued mutations.
    let out = shard.complete_pending_ok(128);
    assert_eq!(out.replies.len(), 2);
    assert!(out.replies.iter().all(|(_, r)| r.is_ok()));
    assert_eq!(shard.engine.next_inode, initial_next + 2);
    assert_eq!(shard.virtual_next_inode, Some(initial_next + 4));

    // Enqueue one more create: it MUST allocate initial_next + 4 (no reuse).
    shard
        .enqueue_mutation(
            FsRequest::Create {
                shard_id: 0,
                parent: 1,
                name: "e".into(),
                meta: InodeMeta::new(0, 0, 0o644, 11),
                now_ms: 11,
                request_id: 5,
                client_id: 1,
            },
            target(5, 0),
            11,
        )
        .unwrap();

    // Commit remaining 3 mutations and verify all 5 allocated inode IDs are distinct.
    make_in_flight(&mut shard, 3, 4);
    let out2 = shard.complete_pending_ok(256);
    assert_eq!(out2.replies.len(), 3);
    assert!(out2.replies.iter().all(|(_, r)| r.is_ok()));

    let mut seen: HashSet<InodeId> = HashSet::new();
    for (p, name) in [(1, "d"), (dir_id, "a"), (dir_id, "b"), (1, "c"), (1, "e")] {
        let Some(DirEntry::Inode(id)) = shard.engine.dir_entries.get(&(p, name.into())) else {
            panic!("missing dirent ({p}, {name})");
        };
        assert!(seen.insert(*id), "duplicate inode id {id} for {name}");
    }
    assert_eq!(seen.len(), 5);
    assert_eq!(shard.engine.next_inode, initial_next + 5);
}

#[test]
fn split_batch_err_drains_dependent_children_and_keeps_unrelated_unique() {
    let coord = RealCoord::new();
    let store = MemStore::default();
    let mut shard = open_test_lsm_shard(&coord, &store, None);
    let initial_next = shard.engine.next_inode;

    // 1. mkdir "dir" (will go into pending_batch and fail)
    shard
        .enqueue_mutation(
            FsRequest::Mkdir {
                shard_id: 0,
                parent: 1,
                name: "dir".into(),
                meta: InodeMeta::new(0, 0, 0o755, 10),
                settings: None,
                request_id: 1,
                client_id: 1,
            },
            target(1, 0),
            10,
        )
        .unwrap();
    let dir_id = match shard.next_batch[0].response {
        FsResponse::Mkdir(id) => id,
        _ => unreachable!(),
    };

    // 2. mkdir "dir/sub" (depends on dir_id)
    shard
        .enqueue_mutation(
            FsRequest::Mkdir {
                shard_id: 0,
                parent: dir_id,
                name: "sub".into(),
                meta: InodeMeta::new(0, 0, 0o755, 10),
                settings: None,
                request_id: 2,
                client_id: 1,
            },
            target(2, 0),
            10,
        )
        .unwrap();
    let sub_id = match shard.next_batch[1].response {
        FsResponse::Mkdir(id) => id,
        _ => unreachable!(),
    };

    // 3. create "dir/sub/grandchild" (transitively depends on dir_id via sub_id)
    shard
        .enqueue_mutation(
            FsRequest::Create {
                shard_id: 0,
                parent: sub_id,
                name: "grandchild".into(),
                meta: InodeMeta::new(0, 0, 0o644, 10),
                now_ms: 10,
                request_id: 3,
                client_id: 1,
            },
            target(3, 0),
            10,
        )
        .unwrap();

    // 4. create "unrelated" under root (independent of failed mkdir "dir")
    shard
        .enqueue_mutation(
            FsRequest::Create {
                shard_id: 0,
                parent: 1,
                name: "unrelated".into(),
                meta: InodeMeta::new(0, 0, 0o644, 10),
                now_ms: 10,
                request_id: 4,
                client_id: 1,
            },
            target(4, 0),
            10,
        )
        .unwrap();
    let unrelated_id = match shard.next_batch[3].response {
        FsResponse::Create(id) => id,
        _ => unreachable!(),
    };

    // Put only mkdir "dir" in flight and fail it with a non-fenced error.
    make_in_flight(&mut shard, 1, 0);
    let out = shard.complete_pending_err(&SnodeClientError::Submit("injected failure".into()));
    assert!(!out.evict_shard);
    // Replies must contain req 1 (dir), req 2 (sub), and req 3 (grandchild).
    let failed_ids: HashSet<u64> = out.replies.iter().map(|(t, _)| t.request_id).collect();
    assert_eq!(failed_ids, HashSet::from([1, 2, 3]));
    assert!(out.replies.iter().all(|(_, r)| !r.is_ok()));

    // Only "unrelated" remains queued, and virtual_next_inode is strictly past it.
    assert_eq!(shard.next_batch.len(), 1);
    assert_eq!(shard.next_batch[0].target.request_id, 4);
    assert_eq!(shard.virtual_next_inode, Some(unrelated_id + 1));

    // Enqueue one more file under root; it must NOT reuse unrelated_id.
    shard
        .enqueue_mutation(
            FsRequest::Create {
                shard_id: 0,
                parent: 1,
                name: "second_unrelated".into(),
                meta: InodeMeta::new(0, 0, 0o644, 11),
                now_ms: 11,
                request_id: 5,
                client_id: 1,
            },
            target(5, 0),
            11,
        )
        .unwrap();
    let second_id = match shard.next_batch[1].response {
        FsResponse::Create(id) => id,
        _ => unreachable!(),
    };
    assert!(second_id > unrelated_id);
    assert_eq!(second_id, initial_next + 4);

    // Commit remaining batch and verify no dangling directory/children exist.
    make_in_flight(&mut shard, 2, 1);
    let ok = shard.complete_pending_ok(128);
    assert!(ok.replies.iter().all(|(_, r)| r.is_ok()));
    assert!(!shard.engine.inodes.contains_key(&dir_id));
    assert!(!shard.engine.inodes.contains_key(&sub_id));
    assert!(!shard.engine.dir_entries.contains_key(&(1, "dir".into())));
    assert_eq!(
        shard.engine.dir_entries.get(&(1, "unrelated".into())),
        Some(&DirEntry::Inode(unrelated_id))
    );
    assert_eq!(
        shard
            .engine
            .dir_entries
            .get(&(1, "second_unrelated".into())),
        Some(&DirEntry::Inode(second_id))
    );
}

#[test]
fn oversized_wal_mutation_rejected_at_ingress_and_flush_outcome() {
    let coord = RealCoord::new();
    let store = MemStore::default();
    let mut shard = open_test_lsm_shard(&coord, &store, None);
    let initial_next = shard.engine.next_inode;

    // First verify a > 64 KiB mutation (2500 extents, ~90 KiB) succeeds now that
    // DEFAULT_MAX_RPC_BYTES is 960 KiB.
    let medium_extents: Vec<FileExtent> = (0..2500u64)
        .map(|i| sealed_extent(i * 4096, 4096, 100 + i as ChunkId, true))
        .collect();
    shard
        .enqueue_mutation_with_store(
            FsRequest::CreateReflink {
                shard_id: 0,
                parent: 1,
                name: "medium_reflink".into(),
                meta: InodeMeta::new(0, 0, 0o644, 10),
                extents: medium_extents,
                now_ms: 10,
                request_id: 99,
                client_id: 1,
            },
            target(99, 0),
            10,
            None,
        )
        .expect("1800-extent (> 64 KiB) CreateReflink must fit within 960 KiB");
    let medium_wal_len = shard.next_batch[0].wal_bytes.len();
    assert!(
        medium_wal_len > 64 * 1024 && medium_wal_len < DEFAULT_MAX_RPC_BYTES,
        "unexpected medium wal_bytes len: {medium_wal_len}"
    );
    shard.next_batch.clear();
    shard.virtual_next_inode = None;
    shard.overlay_inodes.clear();
    shard.overlay_dirents.clear();

    // Construct > 960 KiB encoded CreateReflink (~36 bytes/extent packed).
    let huge_extents: Vec<FileExtent> = (0..30_000u64)
        .map(|i| sealed_extent(i * 4096, 4096, 1000 + i as ChunkId, true))
        .collect();
    let err = shard
        .enqueue_mutation_with_store(
            FsRequest::CreateReflink {
                shard_id: 0,
                parent: 1,
                name: "huge_reflink".into(),
                meta: InodeMeta::new(0, 0, 0o644, 10),
                extents: huge_extents,
                now_ms: 10,
                request_id: 1,
                client_id: 1,
            },
            target(1, 0),
            10,
            None,
        )
        .expect_err("oversized CreateReflink must be rejected at ingress");
    assert!(matches!(err, FsError::RecordTooLarge { .. }), "got {err:?}");
    assert_eq!(err.wire_code(), CODE_INVALID_ARG);
    assert!(shard.next_batch.is_empty());
    assert_eq!(shard.virtual_next_inode, None);
    assert_eq!(shard.engine.next_inode, initial_next);

    // Also verify try_flush_next_batch and retry_pending_on_new_segment return
    // BatchFlushOutcome::RecordTooLarge (never SegmentFull) if an oversized
    // record somehow enters the batch queue.
    shard
        .enqueue_mutation(
            FsRequest::Mkdir {
                shard_id: 0,
                parent: 1,
                name: "oversized_dir".into(),
                meta: InodeMeta::new(0, 0, 0o755, 10),
                settings: None,
                request_id: 2,
                client_id: 1,
            },
            target(2, 0),
            10,
        )
        .unwrap();
    let dir_id = match shard.next_batch[0].response {
        FsResponse::Mkdir(id) => id,
        _ => unreachable!(),
    };
    // Dependent child + unrelated sibling.
    shard
        .enqueue_mutation(
            FsRequest::Create {
                shard_id: 0,
                parent: dir_id,
                name: "dep".into(),
                meta: InodeMeta::new(0, 0, 0o644, 10),
                now_ms: 10,
                request_id: 3,
                client_id: 1,
            },
            target(3, 0),
            10,
        )
        .unwrap();
    shard
        .enqueue_mutation(
            FsRequest::Create {
                shard_id: 0,
                parent: 1,
                name: "ok".into(),
                meta: InodeMeta::new(0, 0, 0o644, 10),
                now_ms: 10,
                request_id: 4,
                client_id: 1,
            },
            target(4, 0),
            10,
        )
        .unwrap();
    shard.next_batch[0].wal_bytes = vec![0u8; DEFAULT_MAX_RPC_BYTES + 1];

    let mut snode = AsyncSnodeClient::from_map(ClusterMap::new(1));
    assert_eq!(
        shard.try_flush_next_batch(&mut snode, 10).unwrap(),
        BatchFlushOutcome::RecordTooLarge
    );

    // Retry path also returns RecordTooLarge cleanly.
    make_in_flight(&mut shard, 1, 0);
    assert_eq!(
        shard.retry_pending_on_new_segment(&mut snode, 10).unwrap(),
        BatchFlushOutcome::RecordTooLarge
    );

    // Failing oversized head mutation drains its dependent child and keeps unrelated op.
    let failed = shard.fail_oversized_head_mutation(CODE_INVALID_ARG, "record too large");
    let failed_ids: HashSet<u64> = failed.iter().map(|(t, _)| t.request_id).collect();
    assert_eq!(failed_ids, HashSet::from([2, 3]));
    assert_eq!(shard.next_batch.len(), 1);
    assert_eq!(shard.next_batch[0].target.request_id, 4);
}

#[test]
fn lsm_replace_extents_validates_and_filters_shared_obsolete_extents() {
    let coord = RealCoord::new();
    let store = MemStore::default();
    let mut shard = open_test_lsm_shard(&coord, &store, None);

    // Create a file with two sealed extents: ext0 (shared=true), ext1 (shared=false).
    shard
        .enqueue_mutation(
            FsRequest::Create {
                shard_id: 0,
                parent: 1,
                name: "f".into(),
                meta: InodeMeta::new(0, 0, 0o644, 10),
                now_ms: 10,
                request_id: 1,
                client_id: 1,
            },
            target(1, 0),
            10,
        )
        .unwrap();
    let fid = match shard.next_batch[0].response {
        FsResponse::Create(id) => id,
        _ => unreachable!(),
    };
    let ext0 = sealed_extent(0, 4096, 500, true);
    let ext1 = sealed_extent(4096, 4096, 501, false);
    for (req_id, ext) in [(2, ext0.clone()), (3, ext1.clone())] {
        shard
            .enqueue_mutation(
                FsRequest::CommitRollingAppend {
                    shard_id: 0,
                    inode: fid,
                    extent: ext,
                    mtime_ms: 11,
                    request_id: req_id,
                    client_id: 1,
                },
                target(req_id, 0),
                11,
            )
            .unwrap();
    }
    make_in_flight(&mut shard, 3, 2);
    shard.complete_pending_ok(128);

    // Overlapping replacement fails.
    assert!(shard
        .enqueue_mutation(
            FsRequest::ReplaceExtents {
                shard_id: 0,
                inode: fid,
                expected_extents_len: 2,
                new_extents: vec![
                    sealed_extent(0, 4096, 600, false),
                    sealed_extent(2048, 6144, 601, false),
                ],
                now_ms: 12,
                request_id: 10,
                client_id: 1,
            },
            target(10, 0),
            12,
        )
        .is_err());

    // Clearing shared flag on same physical chunk fails.
    assert!(shard
        .enqueue_mutation(
            FsRequest::ReplaceExtents {
                shard_id: 0,
                inode: fid,
                expected_extents_len: 2,
                new_extents: vec![
                    sealed_extent(0, 4096, 500, false),
                    sealed_extent(4096, 4096, 601, false),
                ],
                now_ms: 12,
                request_id: 11,
                client_id: 1,
            },
            target(11, 0),
            12,
        )
        .is_err());

    // Valid replacement keeping ext0 (shared=true) and replacing ext1 returns only ext1.
    shard
        .enqueue_mutation(
            FsRequest::ReplaceExtents {
                shard_id: 0,
                inode: fid,
                expected_extents_len: 2,
                new_extents: vec![ext0.clone(), sealed_extent(4096, 4096, 601, false)],
                now_ms: 12,
                request_id: 12,
                client_id: 1,
            },
            target(12, 0),
            12,
        )
        .unwrap();
    match &shard.next_batch[0].response {
        FsResponse::ReplaceExtents(old) => assert_eq!(old, &[ext1]),
        other => panic!("unexpected response: {other:?}"),
    }
}

#[test]
fn evict_cold_entries_bounds_inodes_dirents_and_clock() {
    let coord = RealCoord::new();
    let store = MemStore::default();
    let cap = 4usize;
    let mut shard = open_test_lsm_shard(&coord, &store, Some(cap));

    for i in 0..80u64 {
        let name = format!("f_{i}");
        shard
            .enqueue_mutation(
                FsRequest::Create {
                    shard_id: 0,
                    parent: 1,
                    name: name.clone(),
                    meta: InodeMeta::new(0, 0, 0o644, 10 + i),
                    now_ms: 10 + i,
                    request_id: i + 1,
                    client_id: 1,
                },
                target(i + 1, 0),
                10 + i,
            )
            .unwrap();
        let fid = match shard.next_batch[0].response {
            FsResponse::Create(id) => id,
            _ => unreachable!(),
        };
        make_in_flight(&mut shard, 1, i);
        let out = shard.complete_pending_ok(i.saturating_add(1) * 64);
        assert_eq!(out.lsm_mirror_errors, 0);

        let node = shard.stat_with_store(fid, 10 + i, &store).unwrap();
        assert_eq!(node.kind, InodeKind::File);
        let entry = shard.lookup_with_store(1, &name, 10 + i, &store).unwrap();
        assert_eq!(entry, Some(DirEntry::Inode(fid)));

        // Periodically flush and evict cold entries.
        if shard.lsm_should_flush() {
            assert!(shard
                .flush_lsm_memtable_only(&store, &coord)
                .unwrap());
            assert!(
                shard.engine.inodes.len() <= cap,
                "inodes exceeded cap: {}",
                shard.engine.inodes.len()
            );
            assert!(
                shard.engine.dir_entries.len() <= cap * 2,
                "dirents exceeded 2*cap: {}",
                shard.engine.dir_entries.len()
            );
            assert!(
                shard.inode_clock.len() <= cap,
                "inode_clock exceeded cap: {}",
                shard.inode_clock.len()
            );
            assert!(
                shard.inode_refs.len() <= cap,
                "inode_refs exceeded cap: {}",
                shard.inode_refs.len()
            );
        }
    }

    // Final flush & check all cold files remain readable from LSM.
    shard.flush_lsm_memtable_only(&store, &coord).unwrap();
    let evicted = shard.evict_cold_entries();
    let _ = evicted;
    assert!(shard.engine.inodes.len() <= cap);
    assert!(shard.engine.dir_entries.len() <= cap * 2);
    assert!(shard.inode_clock.len() <= cap);
    assert!(shard.inode_refs.len() <= cap);
    assert!(shard.lookup_with_store(1, "f_0", 999, &store).unwrap().is_some());
}

#[test]
fn touch_inode_clock_compacts_stale_entries_without_eviction() {
    let coord = RealCoord::new();
    let store = MemStore::default();
    let mut shard = open_test_lsm_shard(&coord, &store, Some(100));
    // Simulate stale clock entries for inodes that are no longer in `engine.inodes`.
    for stale_id in 1000..1010 {
        shard.inode_clock.push(stale_id);
        shard.inode_refs.insert(stale_id, true);
    }
    shard.inode_clock_hand = shard.inode_clock.len();
    assert_eq!(shard.engine.inodes.len(), 1);
    shard.touch_inode_clock(1);
    assert_eq!(shard.inode_clock, vec![1]);
    assert_eq!(shard.inode_refs.len(), 1);
    assert_eq!(shard.inode_clock_hand, 0);
}
