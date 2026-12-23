//! Checkpoint, WAL rotation, subtree split, merge, and abort-merge logic for
//! [`ShardEngine`].

use cnode::{ChunkId, PoolId};
use morze_log::{AppendOutcome, LogChunkStore, LogError};

use crate::log_bridge::{load_manifest_from_coord, ShardLogChunkStore, ShardLogManifestStore};
use crate::model::{DirEntry, FsError, Inode, InodeKind};
use crate::shard::{map_log_err, ShardEngine, SubtreeSnapshot};
use crate::shard_table::{self, FsShardId, InodeId, ShardState};
use crate::traits::{CoordClient, ShardStore};
use crate::wal::{encode_checkpoint, ShardCheckpoint, WalOp};

/// Collect deduplicated metadata chunks (WAL segments, LSM WAL, LSM SSTables,
/// and optional checkpoint) associated with `shard_id` for deferred GC.
pub(crate) fn collect_shard_meta_chunks_to_gc(
    coord: &dyn CoordClient,
    shard_id: FsShardId,
    checkpoint_chunk: Option<ChunkId>,
) -> Vec<ChunkId> {
    let mut chunks_to_gc = Vec::new();
    let mut seen_gc = std::collections::BTreeSet::new();
    let mut push_gc = |cid: ChunkId| {
        if seen_gc.insert(cid) {
            chunks_to_gc.push(cid);
        }
    };
    if let Ok(Some(manifest)) = load_manifest_from_coord(coord, shard_id) {
        for seg in manifest.segments {
            push_gc(seg.chunk_id);
        }
    }
    if let Ok(Some(lsm_wal)) = crate::lsm_store::load_lsm_wal_state(coord, shard_id) {
        push_gc(lsm_wal.chunk_id);
    }
    if let Ok(Some(lsm_manifest)) = crate::lsm_store::load_lsm_manifest(coord, shard_id) {
        for level in lsm_manifest.levels {
            for meta in level {
                push_gc(u128::from(meta.chunk_id));
            }
        }
    }
    if let Some(c) = checkpoint_chunk {
        push_gc(c);
    }
    chunks_to_gc
}

impl ShardEngine {
    /// Seal the active WAL segment (best-effort) and roll over to a fresh segment.
    pub fn seal_and_roll_wal(
        &mut self,
        coord: &dyn CoordClient,
        store: &dyn ShardStore,
    ) -> Result<(), FsError> {
        struct BestEffortSealChunkStore<'a> {
            inner: ShardLogChunkStore<'a>,
            fallback_len: u64,
        }

        impl LogChunkStore for BestEffortSealChunkStore<'_> {
            fn append_chunk(
                &mut self,
                pool_id: PoolId,
                chunk_id: ChunkId,
                expected_offset: u64,
                data: &[u8],
            ) -> Result<AppendOutcome, LogError> {
                self.inner
                    .append_chunk(pool_id, chunk_id, expected_offset, data)
            }

            fn seal_chunk(
                &mut self,
                pool_id: PoolId,
                chunk_id: ChunkId,
                epoch: u64,
            ) -> Result<u64, LogError> {
                match self.inner.seal_chunk(pool_id, chunk_id, epoch) {
                    Ok(len) => Ok(len),
                    Err(_) => Ok(self.fallback_len),
                }
            }

            fn get_range(
                &self,
                pool_id: PoolId,
                chunk_id: ChunkId,
                offset: u64,
                len: usize,
            ) -> Result<Vec<u8>, LogError> {
                self.inner.get_range(pool_id, chunk_id, offset, len)
            }

            fn delete_chunk(&mut self, pool_id: PoolId, chunk_id: ChunkId) -> Result<(), LogError> {
                self.inner.delete_chunk(pool_id, chunk_id)
            }
        }

        let fallback_len = self.active_wal_offset();
        let Some(writer) = self.log_writer.as_mut() else {
            return Err(FsError::InvalidState("shard log_writer is not open".into()));
        };
        let mut manifest_store =
            ShardLogManifestStore::new(coord, self.shard_id, self.lease_epoch);
        let mut chunk_store = BestEffortSealChunkStore {
            inner: ShardLogChunkStore(store),
            fallback_len,
        };
        writer
            .seal_and_roll(&mut manifest_store, &mut chunk_store)
            .map_err(map_log_err)?;
        Ok(())
    }

    /// Write an immutable checkpoint chunk, update `cnode` (fenced by `lease_epoch`),
    /// trim obsolete WAL segments via `morze-log`, and delete the previous checkpoint.
    pub fn checkpoint_and_gc(
        &mut self,
        checkpoint_chunk: ChunkId,
        coord: &dyn CoordClient,
        store: &dyn ShardStore,
    ) -> Result<(), FsError> {
        let _map_before = coord.get_map()?;
        let shards_before = shard_table::load_shard_table(coord);
        let rec_before = shards_before
            .get(&self.shard_id)
            .ok_or_else(|| FsError::InvalidState(format!("shard {} missing", self.shard_id)))?;
        let old_ckpt = rec_before.checkpoint_chunk;

        let ckpt = ShardCheckpoint {
            shard_id: self.shard_id,
            root_inode: self.root_inode,
            applied_lsn: self.applied_lsn,
            next_inode: self.next_inode,
            inode_hi: self.inode_hi,
            inodes: self.inodes.clone(),
            dir_entries: self.dir_entries.clone().into_iter().collect(),
        };
        store.put_chunk(self.meta_pool_id, checkpoint_chunk, &encode_checkpoint(&ckpt)?)?;

        shard_table::update_shard_checkpoint(
            coord,
            self.shard_id,
            self.lease_epoch,
            checkpoint_chunk,
            self.applied_lsn,
        )?;

        if let Some(writer) = self.log_writer.as_mut() {
            let mut manifest_store =
                ShardLogManifestStore::new(coord, self.shard_id, self.lease_epoch);
            let mut chunk_store = ShardLogChunkStore(store);
            writer
                .seal_and_roll(&mut manifest_store, &mut chunk_store)
                .map_err(map_log_err)?;
            writer
                .trim_before(self.applied_lsn, &mut manifest_store, &mut chunk_store)
                .map_err(map_log_err)?;
        }

        if let Some(prev) = old_ckpt {
            let _ = store.delete_chunk(self.meta_pool_id, prev);
        }
        Ok(())
    }

    #[allow(clippy::type_complexity)]
    pub(crate) fn collect_subtree(
        &self,
        root: InodeId,
    ) -> (Vec<Inode>, Vec<((InodeId, String), DirEntry)>) {
        let mut stack = vec![root];
        let mut inodes = Vec::new();
        let mut entries = Vec::new();
        while let Some(id) = stack.pop() {
            if let Some(node) = self.inodes.get(&id) {
                let mut cloned = node.clone();
                if id == root {
                    cloned.parent = None;
                }
                inodes.push(cloned);
            }
            for ((p, name), entry) in self
                .dir_entries
                .range((id, String::new())..)
                .take_while(|((p, _), _)| *p == id)
            {
                entries.push(((*p, name.clone()), entry.clone()));
                if let DirEntry::Inode(child) = entry {
                    stack.push(*child);
                }
            }
        }
        (inodes, entries)
    }

    /// Split a subdirectory out into a new child shard registered in `cnode`.
    pub fn split_subtree(
        &mut self,
        parent_dir: InodeId,
        name: &str,
        child_shard: FsShardId,
        child_checkpoint_chunk: ChunkId,
        coord: &dyn CoordClient,
        store: &dyn ShardStore,
    ) -> Result<InodeId, FsError> {
        if child_shard >= crate::lsm_store::SHARD_ID_LIMIT {
            return Err(FsError::InvalidState(format!(
                "child shard id {child_shard} exceeds 24-bit limit {}",
                crate::lsm_store::SHARD_ID_LIMIT
            )));
        }
        let child_root = self.lookup(parent_dir, name)?;
        if self.stat(child_root)?.kind != InodeKind::Dir {
            return Err(FsError::NotADir(child_root));
        }

        shard_table::begin_split(
            coord,
            self.shard_id,
            self.lease_epoch,
            child_shard,
            child_root,
        )?;

        let (sub_inodes, sub_entries) = self.collect_subtree(child_root);
        let removed_ids: Vec<InodeId> = sub_inodes.iter().map(|n| n.id).collect();
        let child_inode_lo = (child_shard + 1) << 32;
        let child_inode_hi = (child_shard + 2) << 32;

        let child_ckpt = ShardCheckpoint {
            shard_id: child_shard,
            root_inode: child_root,
            applied_lsn: 0,
            next_inode: child_inode_lo,
            inode_hi: child_inode_hi,
            inodes: sub_inodes.into_iter().map(|n| (n.id, n)).collect(),
            dir_entries: sub_entries,
        };
        store.put_chunk(
            self.meta_pool_id,
            child_checkpoint_chunk,
            &encode_checkpoint(&child_ckpt)?,
        )?;

        shard_table::commit_split(
            coord,
            self.shard_id,
            self.lease_epoch,
            child_shard,
            child_root,
            child_checkpoint_chunk,
            0,
            child_inode_lo,
            child_inode_hi,
        )?;

        self.commit_wal(
            WalOp::InstallDelegation {
                parent: parent_dir,
                name: name.to_string(),
                child_shard,
                child_root_inode: child_root,
                removed_inodes: removed_ids,
            },
            store,
        )?;
        Ok(child_root)
    }

    /// Child step of merge/dissolve: durably mark `Merging` + `applied_lsn` +
    /// `merge_deadline_ms` in `cnode` and export final snapshot.
    pub fn prepare_merge(
        &self,
        parent_shard: FsShardId,
        now_ms: u64,
        merge_timeout_ms: u64,
        coord: &dyn CoordClient,
    ) -> Result<SubtreeSnapshot, FsError> {
        let merge_deadline_ms = if merge_timeout_ms == 0 {
            0
        } else {
            now_ms.saturating_add(merge_timeout_ms)
        };
        shard_table::begin_merge(
            coord,
            self.shard_id,
            self.lease_epoch,
            parent_shard,
            self.applied_lsn,
            merge_deadline_ms,
        )?;
        let _map = coord.get_map()?;
        let shards = shard_table::load_shard_table(coord);
        let rec = shards
            .get(&self.shard_id)
            .ok_or_else(|| FsError::InvalidState(format!("shard {} missing", self.shard_id)))?;
        let chunks_to_gc =
            collect_shard_meta_chunks_to_gc(coord, self.shard_id, rec.checkpoint_chunk);
        let (inodes, dir_entries) = self.collect_subtree(self.root_inode);
        Ok(SubtreeSnapshot {
            child_shard: self.shard_id,
            child_root_inode: self.root_inode,
            applied_lsn: self.applied_lsn,
            inodes,
            dir_entries,
            chunks_to_gc,
        })
    }

    /// Child step to roll back `Merging -> Active` in `cnode` KV, guarded by
    /// `LeaseEpochEq(self.lease_epoch)`.
    pub fn abort_merge(
        &self,
        parent_shard: FsShardId,
        coord: &dyn CoordClient,
    ) -> Result<(), FsError> {
        shard_table::abort_merge(coord, self.shard_id, self.lease_epoch, parent_shard)
    }

    /// Parent step of merge/dissolve: validate child state + `applied_lsn` +
    /// delegation, import child snapshot, mark child `Dissolved`, and GC the
    /// child shard's obsolete checkpoint and WAL chunks.
    pub fn complete_merge(
        &mut self,
        parent_dir: InodeId,
        name: &str,
        snapshot: SubtreeSnapshot,
        coord: &dyn CoordClient,
        store: &dyn ShardStore,
    ) -> Result<(), FsError> {
        let _map = coord.get_map()?;
        let shards = shard_table::load_shard_table(coord);
        let child_rec = shards
            .get(&snapshot.child_shard)
            .ok_or_else(|| FsError::InvalidState("child shard missing".into()))?;
        if child_rec.state == ShardState::Dissolved {
            return Ok(());
        }
        if child_rec.state != ShardState::Merging {
            return Err(FsError::InvalidState(format!(
                "child shard {} expected Merging, got {:?}",
                snapshot.child_shard, child_rec.state
            )));
        }
        if child_rec.applied_lsn > snapshot.applied_lsn {
            return Err(FsError::InvalidState(format!(
                "child shard {} advanced past snapshot lsn (snapshot={}, persisted={})",
                snapshot.child_shard, snapshot.applied_lsn, child_rec.applied_lsn
            )));
        }
        match self.dir_entries.get(&(parent_dir, name.to_string())) {
            Some(DirEntry::Delegation { child_shard, .. })
                if *child_shard == snapshot.child_shard => {}
            other => {
                return Err(FsError::InvalidState(format!(
                    "parent entry ({parent_dir}, {name:?}) does not delegate to child shard {} (found {other:?})",
                    snapshot.child_shard
                )));
            }
        }
        self.commit_wal(
            WalOp::RemoveDelegationAndImport {
                parent: parent_dir,
                name: name.to_string(),
                inodes: snapshot.inodes,
                dir_entries: snapshot.dir_entries,
            },
            store,
        )?;
        shard_table::commit_merge(
            coord,
            snapshot.child_shard,
            self.shard_id,
            self.lease_epoch,
        )?;
        for chunk in snapshot.chunks_to_gc {
            let _ = store.delete_chunk(self.meta_pool_id, chunk);
        }
        Ok(())
    }
}
