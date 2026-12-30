use super::*;
use std::cell::RefCell;
use std::collections::HashMap;

use crate::model::FsProtectionSpec;
use crate::traits::StoreError;
use morze_log::codec::encode_into;
use morze_log::SegmentMeta;

#[derive(Default)]
pub(crate) struct MemStore {
    chunks: RefCell<HashMap<(PoolId, ChunkId), Vec<u8>>>,
}

impl ShardStore for MemStore {
    fn put_chunk(&self, pool_id: PoolId, chunk_id: ChunkId, data: &[u8]) -> Result<(), StoreError> {
        self.chunks
            .borrow_mut()
            .insert((pool_id, chunk_id), data.to_vec());
        Ok(())
    }

    fn append_chunk(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        data: &[u8],
    ) -> Result<u64, StoreError> {
        let mut map = self.chunks.borrow_mut();
        let entry = map.entry((pool_id, chunk_id)).or_default();
        let actual = entry.len() as u64;
        if offset != actual {
            return Err(StoreError::OffsetMismatch {
                expected: offset,
                got: actual,
            });
        }
        entry.extend_from_slice(data);
        Ok(entry.len() as u64)
    }

    fn get_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<Vec<u8>, StoreError> {
        self.chunks
            .borrow()
            .get(&(pool_id, chunk_id))
            .cloned()
            .ok_or(StoreError::NotFound { pool_id, chunk_id })
    }

    fn get_range(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, StoreError> {
        let map = self.chunks.borrow();
        let buf = map
            .get(&(pool_id, chunk_id))
            .ok_or(StoreError::NotFound { pool_id, chunk_id })?;
        let start = (offset as usize).min(buf.len());
        let end = start.saturating_add(len).min(buf.len());
        Ok(buf[start..end].to_vec())
    }

    fn delete_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<(), StoreError> {
        self.chunks.borrow_mut().remove(&(pool_id, chunk_id));
        Ok(())
    }

    fn seal_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<u64, StoreError> {
        let map = self.chunks.borrow();
        let buf = map
            .get(&(pool_id, chunk_id))
            .ok_or(StoreError::NotFound { pool_id, chunk_id })?;
        Ok(buf.len() as u64)
    }

    fn chunk_len(&self, pool_id: PoolId, chunk_id: ChunkId) -> Result<u64, StoreError> {
        self.seal_chunk(pool_id, chunk_id)
    }

    fn list_chunks(&self, pool_id: PoolId) -> Result<Vec<ChunkId>, StoreError> {
        Ok(self
            .chunks
            .borrow()
            .keys()
            .filter(|(p, _)| *p == pool_id)
            .map(|(_, c)| *c)
            .collect())
    }
}

pub(crate) struct RealCoord {
    state: RefCell<cnode::CnodeState>,
}

impl RealCoord {
    pub(crate) fn new() -> Self {
        Self {
            state: RefCell::new(cnode::CnodeState::new(1)),
        }
    }
}

impl CoordClient for RealCoord {
    fn get_map(&self) -> Result<cnode::ClusterMap, crate::traits::CoordError> {
        Ok(self.state.borrow().map.clone())
    }

    fn propose(
        &self,
        cmd: cnode::CnodeCommand,
    ) -> Result<cnode::MapEpoch, crate::traits::CoordError> {
        self.state
            .borrow_mut()
            .apply(cmd)
            .map_err(crate::traits::CoordError::Map)
    }

    fn kv_get(&self, key: &str) -> Result<Option<cnode::KvEntry>, crate::traits::CoordError> {
        Ok(self.state.borrow().kv.get(key).cloned())
    }

    fn kv_list(
        &self,
        prefix: &str,
    ) -> Result<BTreeMap<String, cnode::KvEntry>, crate::traits::CoordError> {
        Ok(self
            .state
            .borrow()
            .kv
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }

    fn lease_get(
        &self,
        key: &str,
    ) -> Result<Option<cnode::LeaseRecord>, crate::traits::CoordError> {
        Ok(self.state.borrow().leases.get(key).cloned())
    }

    fn lease_list(
        &self,
        prefix: &str,
    ) -> Result<BTreeMap<String, cnode::LeaseRecord>, crate::traits::CoordError> {
        Ok(self
            .state
            .borrow()
            .leases
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }
}

fn open_root_engine(coord: &RealCoord, store: &MemStore) -> ShardEngine {
    shard_table::init_fs_root(coord, 1, 1).unwrap();
    ShardEngine::open_from_store(0, 1, 10_000, 100, coord, store).unwrap()
}

fn append_wal_frame(buf: &mut Vec<u8>, epoch: u64, lsn: u64, op: &WalOp) {
    let payload = morze_lfs_proto::disk_codec::encode_wal_op_packed(op).unwrap();
    encode_into(buf, epoch, lsn, &payload).unwrap();
}

#[test]
fn replay_skips_duplicate_lsn_across_two_segments_no_duplicate_extent() {
    let store = MemStore::default();
    let pool_id = 1;
    let create_op = WalOp::Create {
        parent: 1,
        name: "f".into(),
        inode: 2,
        meta: InodeMeta::new(0, 0, 0o644, 1),
        settings: None,
    };
    let ext_op = WalOp::CommitRollingAppend {
        inode: 2,
        extent: FileExtent {
            file_offset: 0,
            len: 4096,
            pool_id,
            chunk_id: 900,
            chunk_offset: 0,
            protection: FsProtectionSpec::default_r3(),
            sealed: true,
            shared: false,
        },
        new_size: 4096,
        now_ms: 2,
    };

    let mut seg0 = Vec::new();
    append_wal_frame(&mut seg0, 1, 0, &create_op);
    append_wal_frame(&mut seg0, 1, 1, &ext_op);

    let mut seg1 = Vec::new();
    append_wal_frame(&mut seg1, 1, 1, &ext_op);

    store.put_chunk(pool_id, 10, &seg0).unwrap();
    store.put_chunk(pool_id, 11, &seg1).unwrap();

    let manifest = LogManifest {
        log_name: shard_log_name(1),
        epoch: 1,
        next_seg_id: 2,
        trimmed_lsn: 0,
        segments: vec![
            SegmentMeta {
                seg_id: 0,
                pool_id,
                chunk_id: 10,
                start_lsn: 0,
                end_lsn: Some(1),
                byte_len: seg0.len() as u64,
                sealed: true,
            },
            SegmentMeta {
                seg_id: 1,
                pool_id,
                chunk_id: 11,
                start_lsn: 1,
                end_lsn: Some(1),
                byte_len: seg1.len() as u64,
                sealed: true,
            },
        ],
    };

    let engine =
        ShardEngine::replay_readonly_manifest(1, 1, pool_id, None, Some(&manifest), 2, 100, &store)
            .unwrap();
    let inode = engine.inodes.get(&2).expect("file inode 2 must exist");
    assert_eq!(inode.extents.len(), 1);
    assert_eq!(engine.applied_lsn, 2);
}

#[test]
fn replay_fences_stale_epoch_records() {
    let store = MemStore::default();
    let pool_id = 1;
    let create_ok = WalOp::Create {
        parent: 1,
        name: "ok".into(),
        inode: 2,
        meta: InodeMeta::new(0, 0, 0o644, 1),
        settings: None,
    };
    let create_zombie = WalOp::Create {
        parent: 1,
        name: "zombie".into(),
        inode: 3,
        meta: InodeMeta::new(0, 0, 0o644, 2),
        settings: None,
    };

    let mut seg0 = Vec::new();
    append_wal_frame(&mut seg0, 2, 0, &create_ok);
    append_wal_frame(&mut seg0, 1, 1, &create_zombie);
    store.put_chunk(pool_id, 20, &seg0).unwrap();

    let manifest = LogManifest {
        log_name: shard_log_name(1),
        epoch: 2,
        next_seg_id: 1,
        trimmed_lsn: 0,
        segments: vec![SegmentMeta {
            seg_id: 0,
            pool_id,
            chunk_id: 20,
            start_lsn: 0,
            end_lsn: Some(1),
            byte_len: seg0.len() as u64,
            sealed: true,
        }],
    };

    let engine =
        ShardEngine::replay_readonly_manifest(1, 1, pool_id, None, Some(&manifest), 2, 100, &store)
            .unwrap();
    assert!(engine.inodes.contains_key(&2));
    assert!(!engine.inodes.contains_key(&3));
}

#[test]
fn readdir_page_paginates_with_cursor_and_limit() {
    let store = MemStore::default();
    let mut engine =
        ShardEngine::replay_readonly_manifest(1, 1, 1, None, None, 2, 100, &store).unwrap();
    for (i, name) in ["a", "b", "c", "d", "e"].iter().enumerate() {
        let id = 2 + i as InodeId;
        engine
            .inodes
            .insert(id, Inode::new_file(id, 1, InodeMeta::new(0, 0, 0o644, 1), None));
        engine
            .dir_entries
            .insert((1, (*name).to_string()), DirEntry::Inode(id));
    }
    let (p1, more1, cur1) = engine.readdir_page(1, "", 2).unwrap();
    assert!(more1);
    assert_eq!(p1.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(), vec!["a", "b"]);
    assert_eq!(cur1, "b");

    let (p2, more2, cur2) = engine.readdir_page(1, &cur1, 2).unwrap();
    assert!(more2);
    assert_eq!(p2.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(), vec!["c", "d"]);
    assert_eq!(cur2, "d");

    let (p3, more3, cur3) = engine.readdir_page(1, &cur2, 2).unwrap();
    assert!(!more3);
    assert_eq!(p3.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(), vec!["e"]);
    assert_eq!(cur3, "");

    let (all, more_all, cur_all) = engine.readdir_page(1, "", 0).unwrap();
    assert!(!more_all);
    assert_eq!(cur_all, "");
    assert_eq!(all.len(), 5);
}

#[test]
fn self_rename_and_hardlink_lifecycle() {
    let coord = RealCoord::new();
    let store = MemStore::default();
    let mut engine = open_root_engine(&coord, &store);

    let f = engine.create(1, "a", 0, 0, 0o644, None, 10, &store).unwrap();
    // Self-rename must be a no-op and preserve the file.
    let replaced = engine.rename(1, "a", 1, "a", 11, &store).unwrap();
    assert!(replaced.is_empty());
    assert_eq!(engine.lookup(1, "a").unwrap(), f);
    assert_eq!(engine.stat(f).unwrap().nlink, 1);

    // Hardlink increments nlink.
    engine.hardlink(f, 1, "b", 12, &store).unwrap();
    assert_eq!(engine.lookup(1, "b").unwrap(), f);
    assert_eq!(engine.stat(f).unwrap().nlink, 2);

    // Same-inode rename removes "a" and decrements nlink without deleting inode.
    let replaced = engine.rename(1, "a", 1, "b", 13, &store).unwrap();
    assert!(replaced.is_empty());
    assert!(matches!(engine.lookup(1, "a"), Err(FsError::NotFound { .. })));
    assert_eq!(engine.lookup(1, "b").unwrap(), f);
    assert_eq!(engine.stat(f).unwrap().nlink, 1);

    // Re-add hardlink and unlink one; inode stays alive until final unlink.
    engine.hardlink(f, 1, "c", 14, &store).unwrap();
    assert_eq!(engine.stat(f).unwrap().nlink, 2);
    engine.unlink(1, "b", &store).unwrap();
    assert_eq!(engine.stat(f).unwrap().nlink, 1);
    engine.unlink(1, "c", &store).unwrap();
    assert!(matches!(engine.stat(f), Err(FsError::InodeNotFound(_))));
}

#[test]
fn reflink_byte_range_slicing_and_cross_shard_ops() {
    let coord = RealCoord::new();
    let store = MemStore::default();
    let mut engine = open_root_engine(&coord, &store);

    let src = engine.create(1, "src", 0, 0, 0o644, None, 10, &store).unwrap();
    engine
        .commit_rolling_append(
            src,
            FileExtent {
                file_offset: 0,
                len: 1000,
                pool_id: 2,
                chunk_id: 500,
                chunk_offset: 100,
                protection: FsProtectionSpec::default_r3(),
                sealed: true,
                shared: false,
            },
            11,
            &store,
        )
        .unwrap();
    engine
        .commit_rolling_append(
            src,
            FileExtent {
                file_offset: 1000,
                len: 2000,
                pool_id: 2,
                chunk_id: 501,
                chunk_offset: 0,
                protection: FsProtectionSpec::default_r3(),
                sealed: true,
                shared: false,
            },
            12,
            &store,
        )
        .unwrap();

    // Byte-range reflink spanning [500, 1700) -> 500B from chunk 500 + 700B from chunk 501.
    let dst = engine
        .reflink(src, 1, "slice", 500, Some(1200), 13, &store)
        .unwrap();
    let dst_node = engine.stat(dst).unwrap();
    assert_eq!(dst_node.meta.size, 1200);
    assert_eq!(dst_node.extents.len(), 2);
    assert_eq!(dst_node.extents[0].file_offset, 0);
    assert_eq!(dst_node.extents[0].len, 500);
    assert_eq!(dst_node.extents[0].chunk_offset, 600);
    assert!(dst_node.extents[0].shared);
    assert_eq!(dst_node.extents[1].file_offset, 500);
    assert_eq!(dst_node.extents[1].len, 700);
    assert_eq!(dst_node.extents[1].chunk_offset, 0);
    assert!(dst_node.extents[1].shared);
    // Source extents marked shared.
    let src_node = engine.stat(src).unwrap();
    assert!(src_node.extents.iter().all(|e| e.shared));
    assert!(ShardEngine::unshared_chunk_ids(&src_node.extents).is_empty());

    // Cross-shard helpers: MarkExtentsShared + CreateReflink.
    let src2 = engine.create(1, "src2", 0, 0, 0o644, None, 20, &store).unwrap();
    engine
        .commit_rolling_append(
            src2,
            FileExtent {
                file_offset: 0,
                len: 512,
                pool_id: 2,
                chunk_id: 502,
                chunk_offset: 0,
                protection: FsProtectionSpec::default_r3(),
                sealed: true,
                shared: false,
            },
            21,
            &store,
        )
        .unwrap();
    let marked = engine.mark_extents_shared(src2, 22, &store).unwrap();
    assert!(marked.extents.iter().all(|e| e.shared));

    let xdst = engine
        .create_reflink(
            1,
            "xclone",
            InodeMeta::new(0, 0, 0o644, 23),
            marked.extents.clone(),
            23,
            &store,
        )
        .unwrap();
    let xnode = engine.stat(xdst).unwrap();
    assert_eq!(xnode.meta.size, 512);
    assert!(xnode.extents.iter().all(|e| e.shared));
}

#[test]
fn checked_arithmetic_rejects_append_and_reflink_overflow() {
    let coord = RealCoord::new();
    let store = MemStore::default();
    let mut engine = open_root_engine(&coord, &store);

    let f = engine.create(1, "f", 0, 0, 0o644, None, 1, &store).unwrap();
    engine
        .commit_rolling_append(
            f,
            FileExtent {
                file_offset: 0,
                len: u64::MAX - 5,
                pool_id: 2,
                chunk_id: 1,
                chunk_offset: 0,
                protection: FsProtectionSpec::default_r3(),
                sealed: false,
                shared: false,
            },
            2,
            &store,
        )
        .unwrap();
    let err = engine
        .commit_tail_append(f, u64::MAX - 5, 10, 3, &store)
        .unwrap_err();
    assert!(matches!(err, FsError::InvalidState(_)));

    let err = engine
        .create_reflink(
            1,
            "bad",
            InodeMeta::new(0, 0, 0o644, 4),
            vec![FileExtent {
                file_offset: u64::MAX - 2,
                len: 10,
                pool_id: 2,
                chunk_id: 2,
                chunk_offset: 0,
                protection: FsProtectionSpec::default_r3(),
                sealed: true,
                shared: true,
            }],
            4,
            &store,
        )
        .unwrap_err();
    assert!(matches!(err, FsError::InvalidState(_)));
}

#[test]
fn prepare_abort_and_complete_merge_checks() {
    let coord = RealCoord::new();
    let store = MemStore::default();
    let mut parent = open_root_engine(&coord, &store);
    parent.mkdir(1, "sub", 0, 0, 0o755, None, 1, &store).unwrap();
    let child_root = parent
        .split_subtree(1, "sub", 2, 100, &coord, &store)
        .unwrap();

    let child = ShardEngine::open_from_store(2, 1, 10_000, 100, &coord, &store).unwrap();
    assert_eq!(child.root_inode, child_root);

    // Prepare merge marks Merging and records applied_lsn; abort rolls back to Active.
    let snap = child
        .prepare_merge(0, 100, shard_table::DEFAULT_MERGE_TIMEOUT_MS, &coord)
        .unwrap();
    assert_eq!(
        shard_table::load_shard_table(&coord)[&2].state,
        ShardState::Merging
    );
    child.abort_merge(0, &coord).unwrap();
    assert_eq!(
        shard_table::load_shard_table(&coord)[&2].state,
        ShardState::Active
    );

    // Reject complete_merge while child is Active.
    assert!(parent
        .complete_merge(1, "sub", snap.clone(), &coord, &store)
        .is_err());

    // Re-prepare merge and verify stale snapshot lsn is rejected.
    let snap = child
        .prepare_merge(0, 100, shard_table::DEFAULT_MERGE_TIMEOUT_MS, &coord)
        .unwrap();
    assert_eq!(
        shard_table::load_shard_table(&coord)[&2].state,
        ShardState::Merging
    );
    let mut child_rec = shard_table::load_shard_table(&coord)[&2].clone();
    child_rec.applied_lsn = snap.applied_lsn + 1;
    coord.state.borrow_mut().kv.insert(
        shard_table::shard_key(2),
        cnode::KvEntry {
            value: morze_lfs_proto::disk_codec::encode_shard_record_packed(&child_rec).unwrap(),
            version: 1,
            lease_key: None,
        },
    );
    assert!(parent
        .complete_merge(1, "sub", snap.clone(), &coord, &store)
        .is_err());

    // Restore matching LSN and complete merge cleanly; retry is idempotent.
    child_rec.applied_lsn = snap.applied_lsn;
    coord.state.borrow_mut().kv.insert(
        shard_table::shard_key(2),
        cnode::KvEntry {
            value: morze_lfs_proto::disk_codec::encode_shard_record_packed(&child_rec).unwrap(),
            version: 1,
            lease_key: None,
        },
    );
    parent
        .complete_merge(1, "sub", snap.clone(), &coord, &store)
        .unwrap();
    assert_eq!(
        shard_table::load_shard_table(&coord)[&2].state,
        ShardState::Dissolved
    );
    parent
        .complete_merge(1, "sub", snap, &coord, &store)
        .unwrap();
}

#[test]
fn cold_evicted_lsm_shard_faults_targets_on_mutations_and_get_dir_settings() {
    use crate::lsm_shard::{LsmShard, ReplyTarget};
    use crate::lsm_store::{LsmMetadataStore, LsmStoreConfig};
    use crate::wire::FsRequest;

    let coord = RealCoord::new();
    let store = MemStore::default();
    let engine = open_root_engine(&coord, &store);
    let mut lsm_cfg = LsmStoreConfig::new(0, 1);
    lsm_cfg.memtable_flush_threshold = 1;
    let lsm = LsmMetadataStore::open_with_wal(lsm_cfg, &coord, &store).unwrap();
    let mut shard = LsmShard::new(engine).with_lsm(lsm).with_max_cached_inodes(Some(4));
    let _ = shard.sync_lsm_from_engine(&store).unwrap();

    let dir = shard
        .engine
        .mkdir(1, "parent", 0, 0, 0o755, Some(DirSettings::default()), 1, &store)
        .unwrap();
    let mut files = Vec::new();
    for i in 0..8 {
        let f = shard
            .engine
            .create(dir, &format!("f_{i}"), 0, 0, 0o644, None, 2 + i, &store)
            .unwrap();
        files.push(f);
    }
    assert!(shard.sync_lsm_from_engine(&store).unwrap());
    assert!(shard.flush_lsm_memtable_only(&store, &coord).unwrap());
    // Evict cold inodes so `dir` and `f_0` are no longer in `engine.inodes`.
    let _ = shard.evict_cold_entries();
    shard.engine.inodes.remove(&files[0]);
    shard.engine.dir_entries.remove(&(dir, "f_0".to_string()));
    shard.hot_cache.clear();

    let target = ReplyTarget {
        from_lane: None,
        peer_key: 0,
        request_id: 1,
        client_req_id: 0,
        shard_id: 0,
    };
    shard
        .enqueue_mutation_with_store(
            FsRequest::SetPerms {
                shard_id: 0,
                inode: files[0],
                uid: 1000,
                gid: 1000,
                mode: 0o600,
                mtime_ms: 50,
                request_id: 0,
                client_id: 0,
            },
            target,
            50,
            Some(&store),
        )
        .expect("cold-evicted SetPerms must fault inode from LSM");
    shard.next_batch.clear();

    let settings = shard
        .get_dir_settings_with_store(dir, 60, &store)
        .expect("cold-evicted GetDirSettings must fault ancestor chain from LSM");
    assert_eq!(settings.pool_id, None);
}

#[test]
fn split_child_lsm_seeding_and_merge_gc_clean_after_sst_flush() {
    use crate::fsck::check_cluster;
    use crate::lsm_shard::LsmShard;
    use crate::lsm_store::{lsm_manifest_key, lsm_wal_key, LsmMetadataStore, LsmStoreConfig};

    let coord = RealCoord::new();
    let store = MemStore::default();
    let mut parent = open_root_engine(&coord, &store);

    let sub = parent
        .mkdir(1, "sub", 0, 0, 0o755, None, 10, &store)
        .unwrap();
    let _f1 = parent
        .create(sub, "alpha", 0, 0, 0o644, None, 11, &store)
        .unwrap();
    let _f2 = parent
        .create(sub, "beta", 0, 0, 0o644, None, 12, &store)
        .unwrap();

    parent
        .split_subtree(1, "sub", 1, 9001, &coord, &store)
        .unwrap();

    // Open child shard with LsmMetadataStore even though applied_lsn == 0.
    let child_eng = ShardEngine::open_from_store(1, 1, 10_000, 100, &coord, &store).unwrap();
    assert_eq!(child_eng.applied_lsn, 0);
    let mut child_cfg = LsmStoreConfig::new(1, 1);
    child_cfg.memtable_flush_threshold = 1;
    let child_lsm =
        LsmMetadataStore::open_with_wal(child_cfg, &coord, &store).unwrap();
    let mut child_shard = LsmShard::new(child_eng).with_lsm(child_lsm);
    assert!(
        child_shard.sync_lsm_from_engine(&store).unwrap(),
        "freshly split child shard with applied_lsn=0 must seed LSM"
    );

    let (entries, has_more, _) = child_shard
        .readdir_page_with_store(sub, "", 16, 101, &store)
        .unwrap();
    let names: Vec<String> = entries.into_iter().map(|(n, _)| n).collect();
    assert!(!has_more);
    assert_eq!(names, vec!["alpha", "beta"]);

    // Flush child L0 SSTable onto store, then prepare_merge -> complete_merge.
    let child_lsn = child_shard.engine.applied_lsn;
    child_shard
        .lsm_mut()
        .unwrap()
        .put_applied_lsn(child_lsn, child_lsn);
    assert!(child_shard
        .flush_lsm_memtable_only(&store, &coord)
        .unwrap());
    assert!(coord.kv_get(&lsm_manifest_key(1)).unwrap().is_some());

    let snap = child_shard
        .engine
        .prepare_merge(0, 101, shard_table::DEFAULT_MERGE_TIMEOUT_MS, &coord)
        .unwrap();
    assert!(
        snap.chunks_to_gc.len() >= 2,
        "prepare_merge must include checkpoint and LSM SSTable chunks in chunks_to_gc"
    );
    parent
        .complete_merge(1, "sub", snap, &coord, &store)
        .unwrap();
    assert!(coord.kv_get(&lsm_manifest_key(1)).unwrap().is_none());
    assert!(coord.kv_get(&lsm_wal_key(1)).unwrap().is_none());
    assert!(coord
        .kv_get(&crate::log_bridge::wal_manifest_key(1))
        .unwrap()
        .is_none());

    let report = check_cluster(&coord, &store);
    assert!(
        report.is_clean(),
        "fsck must report 0 leaked chunks after merging SST-flushed child: {report:?}"
    );
}

fn run_test_fiber(
    mut fiber: reactor::fiber::GenericFiber<
        crate::server::fibers::LfsFiberOp,
        crate::server::fibers::LfsFiberOutcome,
        crate::server::fibers::FiberResult,
    >,
    coord: &RealCoord,
    store: &MemStore,
) -> crate::server::fibers::FiberResult {
    use crate::server::fibers::{LfsFiberOp, LfsFiberOutcome};
    use morze_cnode_client::sansio::{CnodeOp, CnodeOutcome};
    use morze_cnode_client::CnodeClientError;
    use morze_snode_client::fiber_client::SnodeFiberOp;
    use morze_snode_client::{AsyncSnodeOutcome, SnodeClientError, CODE_NOT_FOUND};
    use reactor::fiber::GenericFiberStatus;

    let map_store_err = |e: StoreError| match e {
        StoreError::NotFound { .. } => SnodeClientError::Rpc {
            code: CODE_NOT_FOUND,
            message: e.to_string(),
        },
        other => SnodeClientError::Submit(other.to_string()),
    };

    let mut status = fiber.start();
    loop {
        let outcome = match status {
            GenericFiberStatus::Done(res) => return res,
            GenericFiberStatus::Waiting(LfsFiberOp::Cnode(op)) => {
                let co = match op {
                    CnodeOp::GetMap { .. } => match coord.get_map() {
                        Ok(m) => CnodeOutcome::Map(m),
                        Err(e) => CnodeOutcome::Error(CnodeClientError::Rpc {
                            code: 1,
                            message: e.to_string(),
                        }),
                    },
                    CnodeOp::SyncMap { since_epoch } => match coord.get_map() {
                        Ok(m) if m.map_epoch == since_epoch => CnodeOutcome::MapOpt(None),
                        Ok(m) => CnodeOutcome::MapOpt(Some(m)),
                        Err(e) => CnodeOutcome::Error(CnodeClientError::Rpc {
                            code: 1,
                            message: e.to_string(),
                        }),
                    },
                    CnodeOp::KvGet { key } => match coord.kv_get(&key) {
                        Ok(v) => CnodeOutcome::KvGet(v.map(|e| (key, e))),
                        Err(e) => CnodeOutcome::Error(CnodeClientError::Rpc {
                            code: 1,
                            message: e.to_string(),
                        }),
                    },
                    CnodeOp::KvList {
                        prefix,
                        cursor,
                        limit,
                    } => match coord.kv_list(&prefix) {
                        Ok(all) => {
                            let lim = limit as usize;
                            let entries: Vec<_> = all
                                .into_iter()
                                .filter(|(k, _)| cursor.is_empty() || k.as_str() > cursor.as_str())
                                .take(lim)
                                .collect();
                            let next_cursor = if entries.len() < lim {
                                String::new()
                            } else {
                                entries
                                    .last()
                                    .map(|(k, _)| k.clone())
                                    .unwrap_or_default()
                            };
                            CnodeOutcome::KvList {
                                entries,
                                next_cursor,
                            }
                        }
                        Err(e) => CnodeOutcome::Error(CnodeClientError::Rpc {
                            code: 1,
                            message: e.to_string(),
                        }),
                    },
                    CnodeOp::LeaseGet { key } => match coord.lease_get(&key) {
                        Ok(v) => CnodeOutcome::LeaseGet(v),
                        Err(e) => CnodeOutcome::Error(CnodeClientError::Rpc {
                            code: 1,
                            message: e.to_string(),
                        }),
                    },
                    CnodeOp::LeaseList {
                        prefix,
                        cursor,
                        limit,
                    } => match coord.lease_list(&prefix) {
                        Ok(all) => {
                            let lim = limit as usize;
                            let leases: Vec<_> = all
                                .into_iter()
                                .filter(|(k, _)| cursor.is_empty() || k.as_str() > cursor.as_str())
                                .take(lim)
                                .map(|(_, v)| v)
                                .collect();
                            let next_cursor = if leases.len() < lim {
                                String::new()
                            } else {
                                leases
                                    .last()
                                    .map(|r| r.key.clone())
                                    .unwrap_or_default()
                            };
                            CnodeOutcome::LeaseList {
                                leases,
                                next_cursor,
                            }
                        }
                        Err(e) => CnodeOutcome::Error(CnodeClientError::Rpc {
                            code: 1,
                            message: e.to_string(),
                        }),
                    },
                    CnodeOp::Propose(cmd) => match coord.propose(cmd) {
                        Ok(ep) => CnodeOutcome::Proposed(ep),
                        Err(e) => CnodeOutcome::Error(CnodeClientError::Rpc {
                            code: 1,
                            message: e.to_string(),
                        }),
                    },
                    other => CnodeOutcome::Error(CnodeClientError::Submit(format!(
                        "unsupported test cnode op: {other:?}"
                    ))),
                };
                LfsFiberOutcome::Cnode(co)
            }
            GenericFiberStatus::Waiting(LfsFiberOp::Snode(op)) => {
                let so = match op {
                    SnodeFiberOp::Put {
                        pool_id,
                        chunk_id,
                        data,
                        ..
                    } => match store.put_chunk(pool_id, chunk_id, &data) {
                        Ok(()) => AsyncSnodeOutcome::PutOk {
                            acked: 1,
                            degraded: false,
                        },
                        Err(e) => AsyncSnodeOutcome::Error(map_store_err(e)),
                    },
                    SnodeFiberOp::Append {
                        pool_id,
                        chunk_id,
                        offset,
                        data,
                        ..
                    } => match store.append_chunk(pool_id, chunk_id, offset, &data) {
                        Ok(new_len) => AsyncSnodeOutcome::AppendOk {
                            new_len,
                            degraded: false,
                        },
                        Err(e) => AsyncSnodeOutcome::Error(map_store_err(e)),
                    },
                    SnodeFiberOp::Seal {
                        pool_id, chunk_id, ..
                    } => match store.seal_chunk(pool_id, chunk_id) {
                        Ok(final_len) => AsyncSnodeOutcome::SealOk { final_len },
                        Err(e) => AsyncSnodeOutcome::Error(map_store_err(e)),
                    },
                    SnodeFiberOp::Get {
                        pool_id, chunk_id, ..
                    } => match store.get_chunk(pool_id, chunk_id) {
                        Ok(data) => AsyncSnodeOutcome::GetOk { data },
                        Err(e) => AsyncSnodeOutcome::Error(map_store_err(e)),
                    },
                    SnodeFiberOp::GetRange {
                        pool_id,
                        chunk_id,
                        offset,
                        len,
                        ..
                    } => match store.get_range(pool_id, chunk_id, offset, len as usize) {
                        Ok(data) => AsyncSnodeOutcome::GetOk { data },
                        Err(e) => AsyncSnodeOutcome::Error(map_store_err(e)),
                    },
                    SnodeFiberOp::Delete {
                        pool_id, chunk_id, ..
                    } => match store.delete_chunk(pool_id, chunk_id) {
                        Ok(()) => AsyncSnodeOutcome::DeleteOk { acked: 1 },
                        Err(e) => AsyncSnodeOutcome::Error(map_store_err(e)),
                    },
                    SnodeFiberOp::Repair { .. } => AsyncSnodeOutcome::RepairOk { repaired: 0 },
                    SnodeFiberOp::GetIntoMr { .. }
                    | SnodeFiberOp::GetRangeIntoMr { .. } => {
                        AsyncSnodeOutcome::Error(SnodeClientError::RdmaFallbackRequired(
                            "in-memory test harness has no RDMA MR transport".into(),
                        ))
                    }
                };
                LfsFiberOutcome::Snode(so)
            }
        };
        status = fiber.resume(outcome);
    }
}

#[test]
fn flush_and_checkpoint_fiber_hydrates_evicted_inodes_from_lsm() {
    use crate::lsm_shard::LsmShard;
    use crate::lsm_store::{LsmMetadataStore, LsmStoreConfig};
    use crate::server::fibers::{spawn_flush_and_checkpoint_fiber, FiberResult};

    let coord = RealCoord::new();
    let store = MemStore::default();
    let engine = open_root_engine(&coord, &store);
    let mut lsm_cfg = LsmStoreConfig::new(0, 1);
    lsm_cfg.memtable_flush_threshold = 4;
    let lsm = LsmMetadataStore::open_with_wal(lsm_cfg, &coord, &store).unwrap();
    let mut shard = LsmShard::new(engine)
        .with_lsm(lsm)
        .with_max_cached_inodes(Some(4));

    let mut file_ids = Vec::new();
    for i in 0..12u64 {
        let name = format!("file_{i}");
        let id = shard
            .engine
            .create(1, &name, 0, 0, 0o644, None, 100 + i, &store)
            .unwrap();
        file_ids.push((name, id));
    }
    assert!(shard.sync_lsm_from_engine(&store).unwrap());
    assert!(shard.flush_lsm_memtable_only(&store, &coord).unwrap());
    assert!(
        shard.engine.inodes.len() <= 4,
        "expected cold inodes evicted to <= 4, got {}",
        shard.engine.inodes.len()
    );

    let ckpt_chunk: ChunkId = 55_555;
    let map = std::sync::Arc::new(coord.get_map().unwrap());
    let fiber = spawn_flush_and_checkpoint_fiber(0, Box::new(shard), Some(ckpt_chunk), false, Some(map));
    let FiberResult::FlushedAndCheckpointed {
        stale_lease,
        checkpoint_error,
        ..
    } = run_test_fiber(fiber, &coord, &store)
    else {
        panic!("expected FlushedAndCheckpointed");
    };
    assert!(!stale_lease);
    assert!(!checkpoint_error);

    // Reopen from checkpoint alone with zero WAL manifest.
    let reopened =
        ShardEngine::replay_readonly_manifest(0, 1, 1, Some(ckpt_chunk), None, 2, 1 << 32, &store)
            .unwrap();
    for (name, id) in file_ids {
        assert_eq!(reopened.lookup(1, &name).unwrap(), id);
        assert!(reopened.inodes.contains_key(&id));
    }
}

#[test]
fn replay_missing_from_engine_tombstones_unlinked_inodes_extents_and_dirents() {
    use crate::lsm_store::{LsmMetadataStore, LsmStoreConfig};

    let coord = RealCoord::new();
    let store = MemStore::default();
    let mut engine = open_root_engine(&coord, &store);

    let victim = engine
        .create(1, "victim", 0, 0, 0o644, None, 10, &store)
        .unwrap();
    let survivor = engine
        .create(1, "survivor", 0, 0, 0o644, None, 11, &store)
        .unwrap();

    // Give victim one extent and survivor two extents before flushing to LSM.
    let ext0 = FileExtent {
        file_offset: 0,
        len: 4096,
        pool_id: 1,
        chunk_id: 700,
        chunk_offset: 0,
        protection: FsProtectionSpec::default_r3(),
        sealed: true,
        shared: false,
    };
    let ext1 = FileExtent {
        file_offset: 4096,
        len: 4096,
        pool_id: 1,
        chunk_id: 701,
        chunk_offset: 0,
        protection: FsProtectionSpec::default_r3(),
        sealed: true,
        shared: false,
    };
    engine
        .commit_rolling_append(victim, ext0.clone(), 12, &store)
        .unwrap();
    engine
        .commit_rolling_append(survivor, ext0.clone(), 13, &store)
        .unwrap();
    engine
        .commit_rolling_append(survivor, ext1, 14, &store)
        .unwrap();

    let mut cfg = LsmStoreConfig::new(0, 1);
    cfg.memtable_flush_threshold = 1;
    let mut lsm = LsmMetadataStore::open_with_wal(cfg.clone(), &coord, &store).unwrap();
    assert!(lsm.replay_missing_from_engine(&store, &engine).unwrap());
    assert!(lsm
        .flush_memtable_no_compact(&store, &coord, engine.lease_epoch)
        .unwrap()
        .is_some());

    // Unlink victim and coalesce survivor's two 4096B extents into one 8192B extent
    // in ShardEngine without mirroring to LSM.
    let coalesced = FileExtent {
        file_offset: 0,
        len: 8192,
        pool_id: 1,
        chunk_id: 702,
        chunk_offset: 0,
        protection: FsProtectionSpec::default_r3(),
        sealed: true,
        shared: false,
    };
    engine.unlink(1, "victim", &store).unwrap();
    engine
        .replace_extents(survivor, 2, vec![coalesced.clone()], 20, &store)
        .unwrap();

    // Failover: reopen LSM store from coord+store and reconcile against authoritative engine.
    let mut lsm_after = LsmMetadataStore::open_with_wal(cfg.clone(), &coord, &store).unwrap();
    assert!(lsm_after
        .replay_missing_from_engine(&store, &engine)
        .unwrap());
    assert_eq!(lsm_after.get_dirent(&store, 1, "victim").unwrap(), None);
    assert_eq!(lsm_after.get_inode(&store, victim).unwrap(), None);
    assert!(lsm_after
        .get_inode_extents(&store, victim)
        .unwrap()
        .is_empty());

    assert_eq!(
        lsm_after.get_dirent(&store, 1, "survivor").unwrap(),
        Some(DirEntry::Inode(survivor))
    );
    let surv_inode = lsm_after.get_inode(&store, survivor).unwrap().unwrap();
    assert_eq!(surv_inode.extents, vec![coalesced.clone()]);

    // Flush tombstones and reopen again to verify victim does not resurrect from SSTables.
    assert!(lsm_after
        .flush_memtable_no_compact(&store, &coord, engine.lease_epoch)
        .unwrap()
        .is_some());
    let mut lsm_reopened = LsmMetadataStore::open_with_wal(cfg, &coord, &store).unwrap();
    assert_eq!(lsm_reopened.get_dirent(&store, 1, "victim").unwrap(), None);
    assert_eq!(lsm_reopened.get_inode(&store, victim).unwrap(), None);
    assert!(lsm_reopened
        .get_inode_extents(&store, victim)
        .unwrap()
        .is_empty());
    let surv_reopened = lsm_reopened.get_inode(&store, survivor).unwrap().unwrap();
    assert_eq!(surv_reopened.extents, vec![coalesced]);
}

#[test]
fn merge_deadline_auto_aborts_expired_merge_on_reopen_and_keeps_unexpired_frozen() {
    use crate::server::fibers::{
        spawn_auto_abort_merge_fiber, spawn_open_shard_fiber, FiberResult,
    };
    use crate::shard_table::MergeAbortOutcome;

    let coord = RealCoord::new();
    let store = MemStore::default();
    let mut parent = open_root_engine(&coord, &store);
    parent.mkdir(1, "sub", 0, 0, 0o755, None, 1, &store).unwrap();
    parent.split_subtree(1, "sub", 2, 100, &coord, &store).unwrap();

    let child = ShardEngine::open_from_store(2, 1, 1_050, 1_000, &coord, &store).unwrap();
    let _snap = child.prepare_merge(0, 1_000, 50, &coord).unwrap();
    let rec = shard_table::load_shard_table(&coord)[&2].clone();
    assert_eq!(rec.state, ShardState::Merging);
    assert_eq!(rec.merge_deadline_ms, 1_050);

    // Reopening BEFORE deadline keeps shard frozen and state Merging.
    // Short lease TTL (30 ms) expires at 1_050 so node 2 can take over at 1_060.
    let fiber = spawn_open_shard_fiber(2, 1, 30, 1_020, false, None, None);
    let FiberResult::Opened { result, .. } = run_test_fiber(fiber, &coord, &store) else {
        panic!("expected Opened");
    };
    let (mut shard_before, _, _) = match *result {
        Ok(v) => v,
        Err((e, _)) => panic!("open shard before deadline failed: {e:?}"),
    };
    assert!(shard_before.frozen);
    assert_eq!(shard_before.merge_deadline_ms, 1_050);
    assert_eq!(
        shard_table::load_shard_table(&coord)[&2].state,
        ShardState::Merging
    );

    // Auto-abort fiber BEFORE deadline keeps shard frozen.
    let map = std::sync::Arc::new(coord.get_map().unwrap());
    let fiber = spawn_auto_abort_merge_fiber(2, shard_before, 1_020, Some(map.clone()));
    let FiberResult::MergeAutoAborted {
        shard,
        stale_lease,
        error,
        ..
    } = run_test_fiber(fiber, &coord, &store)
    else {
        panic!("expected MergeAutoAborted");
    };
    assert!(!stale_lease);
    assert!(error.is_none());
    assert!(shard.frozen);
    shard_before = shard;

    // Auto-abort fiber fails closed when another node steals the lease epoch.
    shard_table::acquire_shard_lease(&coord, 2, 2, 20_000, 1_060).unwrap();
    let fiber = spawn_auto_abort_merge_fiber(2, shard_before, 1_060, Some(map));
    let FiberResult::MergeAutoAborted {
        shard: fenced_shard,
        stale_lease,
        error,
        ..
    } = run_test_fiber(fiber, &coord, &store)
    else {
        panic!("expected MergeAutoAborted");
    };
    assert!(stale_lease);
    assert!(error.is_some());
    assert!(fenced_shard.frozen, "must never unfreeze when CAS fails");
    assert_eq!(
        shard_table::load_shard_table(&coord)[&2].state,
        ShardState::Merging
    );

    // Reopening AT/PAST deadline auto-aborts the expired merge and allows writes.
    let fiber = spawn_open_shard_fiber(2, 2, 10_000, 1_060, false, None, None);
    let FiberResult::Opened { result, .. } = run_test_fiber(fiber, &coord, &store) else {
        panic!("expected Opened");
    };
    let (mut shard_after, lease_epoch, _) = match *result {
        Ok(v) => v,
        Err((e, _)) => panic!("open shard after deadline failed: {e:?}"),
    };
    assert!(!shard_after.frozen);
    assert_eq!(shard_after.merge_deadline_ms, 0);
    let rec_after = shard_table::load_shard_table(&coord)[&2].clone();
    assert_eq!(rec_after.state, ShardState::Active);
    assert_eq!(rec_after.merge_deadline_ms, 0);

    // Calling abort_expired_merge when already Active is idempotent.
    assert_eq!(
        shard_table::abort_expired_merge(&coord, 2, lease_epoch, 1_060).unwrap(),
        MergeAbortOutcome::AlreadyActive
    );

    // Shard accepts writes cleanly after auto-abort.
    let root = shard_after.engine.root_inode;
    let new_file = shard_after
        .engine
        .create(root, "after_abort", 0, 0, 0o644, None, 1_061, &store)
        .unwrap();
    assert_eq!(
        shard_after.engine.lookup(root, "after_abort").unwrap(),
        new_file
    );
}

#[test]
fn replace_extents_validation_rejects_invalid_and_preserves_shared() {
    let coord = RealCoord::new();
    let store = MemStore::default();
    let mut engine = open_root_engine(&coord, &store);

    let file = engine
        .create(1, "data", 0, 0, 0o644, None, 10, &store)
        .unwrap();
    let ext0 = FileExtent {
        file_offset: 0,
        len: 4096,
        pool_id: 2,
        chunk_id: 100,
        chunk_offset: 0,
        protection: FsProtectionSpec::default_r3(),
        sealed: true,
        shared: false,
    };
    let ext1 = FileExtent {
        file_offset: 4096,
        len: 4096,
        pool_id: 2,
        chunk_id: 101,
        chunk_offset: 0,
        protection: FsProtectionSpec::default_r3(),
        sealed: true,
        shared: false,
    };
    engine
        .commit_rolling_append(file, ext0.clone(), 11, &store)
        .unwrap();
    engine
        .commit_rolling_append(file, ext1.clone(), 12, &store)
        .unwrap();

    // Overlapping new extents.
    assert!(engine
        .replace_extents(
            file,
            2,
            vec![
                FileExtent { chunk_id: 200, ..ext0.clone() },
                FileExtent { file_offset: 2048, len: 6144, chunk_id: 201, ..ext1.clone() },
            ],
            13,
            &store,
        )
        .is_err());

    // Gap between new extents.
    assert!(engine
        .replace_extents(
            file,
            2,
            vec![
                FileExtent { len: 2048, chunk_id: 200, ..ext0.clone() },
                FileExtent { chunk_id: 201, ..ext1.clone() },
            ],
            13,
            &store,
        )
        .is_err());

    // Unsealed new extent.
    assert!(engine
        .replace_extents(
            file,
            2,
            vec![
                FileExtent { sealed: false, chunk_id: 200, ..ext0.clone() },
                FileExtent { chunk_id: 201, ..ext1.clone() },
            ],
            13,
            &store,
        )
        .is_err());

    // Total size mismatch.
    assert!(engine
        .replace_extents(
            file,
            2,
            vec![FileExtent { chunk_id: 200, ..ext0.clone() }],
            13,
            &store,
        )
        .is_err());

    // Reflink marks existing extents shared.
    let _clone = engine
        .reflink(file, 1, "clone", 0, Some(4096), 14, &store)
        .unwrap();

    // Attempting to clear `shared` on the same physical chunk must fail.
    assert!(engine
        .replace_extents(
            file,
            2,
            vec![
                FileExtent { shared: false, ..ext0.clone() },
                FileExtent { chunk_id: 201, ..ext1.clone() },
            ],
            15,
            &store,
        )
        .is_err());

    // Keeping ext0 shared and replacing unshared ext1 returns ONLY ext1 as obsolete.
    let new_ext1 = FileExtent { chunk_id: 201, ..ext1.clone() };
    let obsolete = engine
        .replace_extents(
            file,
            2,
            vec![FileExtent { shared: true, ..ext0.clone() }, new_ext1],
            16,
            &store,
        )
        .unwrap();
    assert_eq!(obsolete, vec![ext1]);

    // CoW-replacing even the shared extent with a fresh chunk still excludes the
    // old shared extent from obsolete extents.
    let cow_all = FileExtent {
        file_offset: 0,
        len: 8192,
        pool_id: 2,
        chunk_id: 300,
        chunk_offset: 0,
        protection: FsProtectionSpec::default_r3(),
        sealed: true,
        shared: false,
    };
    let obsolete2 = engine
        .replace_extents(file, 2, vec![cow_all], 17, &store)
        .unwrap();
    assert_eq!(obsolete2.len(), 1);
    assert_eq!(obsolete2[0].chunk_id, 201);
}
