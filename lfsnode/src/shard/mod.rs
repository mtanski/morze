//! Sans-IO `ShardEngine` state machine driving one metadata shard.
//!
//! All mutations are durably appended to the active per-`lease_epoch` WAL chunk
//! via `ShardStore::append_chunk` before advancing in-memory state.

mod apply;
mod data_ops;
mod split_merge;
#[cfg(test)]
pub(crate) mod tests;

use std::collections::BTreeMap;

use cnode::{ChunkId, NodeId, PoolId, ProtectionSpec};
use morze_log::{
    LogConfig, LogError, LogManifest, LogManifestStore, LogReader, LogWriter,
    DEFAULT_MAX_RPC_BYTES,
};

use crate::log_bridge::{
    load_manifest_from_coord, shard_log_name, ShardLogChunkStore, ShardLogManifestStore,
};
use crate::model::{DirEntry, DirSettings, FileExtent, FsError, Inode, InodeKind, InodeMeta};
use crate::shard_table::{self, FsShardId, InodeId, ShardState};
use crate::traits::{CoordClient, ShardStore};
use crate::wal::{decode_checkpoint, WalOp};

pub(crate) fn map_log_err(err: LogError) -> FsError {
    match err {
        LogError::Sealed => FsError::StaleLease("log segment sealed".into()),
        LogError::StaleEpoch { expected, actual } => FsError::StaleLease(format!(
            "stale writer epoch: expected {expected}, actual {actual}"
        )),
        LogError::LeaseHeld {
            owner,
            expires_at_ms,
        } => FsError::StaleLease(format!(
            "lease held by owner {owner} until {expires_at_ms}ms"
        )),
        LogError::Io(msg) => FsError::Store(crate::traits::StoreError::Io(msg)),
        other => FsError::Corrupt(other.to_string()),
    }
}

struct NoopManifestStore;

impl LogManifestStore for NoopManifestStore {
    fn acquire_epoch(&mut self, _: &str, _: u64, _: u64, _: u64) -> Result<u64, LogError> {
        Err(LogError::Io("manifest store unavailable".into()))
    }

    fn load_manifest(&self, _: &str) -> Result<Option<LogManifest>, LogError> {
        Err(LogError::Io("manifest store unavailable".into()))
    }

    fn cas_manifest(&mut self, _: u64, _: &LogManifest) -> Result<(), LogError> {
        Err(LogError::Io(
            "segment rollover requires checkpoint or coord".into(),
        ))
    }
}

struct StaticManifestStore<'a>(&'a LogManifest);

impl LogManifestStore for StaticManifestStore<'_> {
    fn acquire_epoch(&mut self, _: &str, _: u64, _: u64, _: u64) -> Result<u64, LogError> {
        Ok(self.0.epoch)
    }

    fn load_manifest(&self, _: &str) -> Result<Option<LogManifest>, LogError> {
        Ok(Some(self.0.clone()))
    }

    fn cas_manifest(&mut self, _: u64, _: &LogManifest) -> Result<(), LogError> {
        Err(LogError::Io("read-only manifest store".into()))
    }
}

/// Exported subtree handed from child to parent during merge/dissolve.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubtreeSnapshot {
    pub child_shard: FsShardId,
    pub child_root_inode: InodeId,
    pub applied_lsn: u64,
    pub inodes: Vec<Inode>,
    pub dir_entries: Vec<((InodeId, String), DirEntry)>,
    pub chunks_to_gc: Vec<ChunkId>,
}

pub use morze_lfs_proto::slice_extents_for_reflink;

/// Validate a single extent's `file_offset + len` and `chunk_offset + len` arithmetic.
pub fn validate_extent_ranges(ext: &FileExtent) -> Result<(u64, u64), FsError> {
    morze_lfs_proto::validate_extent_ranges(ext).map_err(FsError::InvalidState)
}

/// Validate incoming extents for `CreateReflink`: all sealed, checked arithmetic,
/// non-overlapping ascending `file_offset` order. Returns `(total_size, shared_extents)`.
pub fn validate_reflink_extents(extents: &[FileExtent]) -> Result<(u64, Vec<FileExtent>), FsError> {
    let mut prev_end = 0u64;
    let mut out = Vec::with_capacity(extents.len());
    for ext in extents {
        if !ext.sealed {
            return Err(FsError::InvalidState(
                "cannot create reflink from unsealed extent".into(),
            ));
        }
        let (file_end, _) = validate_extent_ranges(ext)?;
        if ext.file_offset < prev_end {
            return Err(FsError::InvalidState(format!(
                "reflink extents overlap or are out of order: offset {} < prev_end {}",
                ext.file_offset, prev_end
            )));
        }
        prev_end = file_end;
        let mut cloned = ext.clone();
        cloned.shared = true;
        out.push(cloned);
    }
    Ok((prev_end, out))
}

/// Validate `ReplaceExtents` against the current inode state.
///
/// Enforces:
/// - `node` is a regular file with all existing extents sealed
/// - `node.extents.len() == expected_extents_len`
/// - every replacement extent is sealed with valid arithmetic ranges
/// - replacement extents are ascending, non-overlapping, gap-free, and sum to `node.meta.size`
/// - any replacement extent overlapping an existing `shared` extent on the same
///   `(pool_id, chunk_id)` range preserves `shared == true`
///
/// Returns the obsolete **unshared** extents eligible for reclamation.
pub fn validate_replace_extents(
    node: &Inode,
    expected_extents_len: usize,
    new_extents: &[FileExtent],
) -> Result<Vec<FileExtent>, FsError> {
    if node.kind != InodeKind::File {
        return Err(FsError::NotAFile(node.id));
    }
    if node.extents.iter().any(|e| !e.sealed) {
        return Err(FsError::InvalidState(format!(
            "cannot replace extents on inode {}: unsealed extent present",
            node.id
        )));
    }
    if node.extents.len() != expected_extents_len {
        return Err(FsError::InvalidState(format!(
            "extent count mismatch on inode {}: expected {expected_extents_len}, got {}",
            node.id,
            node.extents.len()
        )));
    }
    let mut expected_offset = 0u64;
    for ext in new_extents {
        if !ext.sealed {
            return Err(FsError::InvalidState(format!(
                "cannot replace extents on inode {}: new extent is unsealed",
                node.id
            )));
        }
        let (file_end, _) = validate_extent_ranges(ext)?;
        if ext.file_offset != expected_offset {
            return Err(FsError::InvalidState(format!(
                "replacement extents for inode {} must be contiguous and ascending: expected offset {expected_offset}, got {}",
                node.id, ext.file_offset
            )));
        }
        expected_offset = file_end;
    }
    if expected_offset != node.meta.size {
        return Err(FsError::InvalidState(format!(
            "replacement extents total size mismatch on inode {}: expected {}, got {expected_offset}",
            node.id, node.meta.size
        )));
    }
    for old in node.extents.iter().filter(|e| e.shared) {
        let old_end = old.chunk_offset.saturating_add(old.len);
        for ext in new_extents {
            if ext.pool_id == old.pool_id && ext.chunk_id == old.chunk_id {
                let new_end = ext.chunk_offset.saturating_add(ext.len);
                if ext.chunk_offset < old_end && old.chunk_offset < new_end && !ext.shared {
                    return Err(FsError::InvalidState(format!(
                        "cannot clear shared flag on reflinked chunk {} for inode {}",
                        old.chunk_id, node.id
                    )));
                }
            }
        }
    }
    Ok(node
        .extents
        .iter()
        .filter(|e| !e.shared)
        .cloned()
        .collect())
}

/// In-memory state of one active metadata shard, replayable from checkpoint + WAL.
pub struct ShardEngine {
    pub shard_id: FsShardId,
    pub root_inode: InodeId,
    pub meta_pool_id: PoolId,
    pub leader_lfsnode: NodeId,
    pub lease_epoch: u64,
    pub log_writer: Option<LogWriter>,
    pub applied_lsn: u64,
    pub next_inode: InodeId,
    pub inode_hi: InodeId,
    pub inodes: BTreeMap<InodeId, Inode>,
    pub dir_entries: BTreeMap<(InodeId, String), DirEntry>,
}

impl ShardEngine {
    pub fn active_wal_chunk(&self) -> ChunkId {
        self.log_writer
            .as_ref()
            .and_then(|w| w.manifest().segments.last().map(|s| s.chunk_id))
            .unwrap_or(0)
    }

    pub fn active_wal_offset(&self) -> u64 {
        self.log_writer
            .as_ref()
            .and_then(|w| w.manifest().segments.last().map(|s| s.byte_len))
            .unwrap_or(0)
    }

    /// Update the shard's active lease epoch after a lease renewal.
    pub fn set_lease_epoch(&mut self, lease_epoch: u64) {
        self.lease_epoch = lease_epoch;
        if let Some(writer) = self.log_writer.as_mut() {
            writer.set_epoch(lease_epoch);
        }
    }

    /// Acquire a lease for `shard_id` via `cnode`, open the shard's `morze-log`
    /// WAL, load the latest checkpoint chunk if present, and replay WAL records.
    pub fn open_from_store(
        shard_id: FsShardId,
        lfsnode_id: NodeId,
        lease_until_ms: u64,
        now_ms: u64,
        coord: &dyn CoordClient,
        store: &dyn ShardStore,
    ) -> Result<Self, FsError> {
        let rec = shard_table::acquire_shard_lease(
            coord,
            shard_id,
            lfsnode_id,
            lease_until_ms,
            now_ms,
        )?;
        if rec.state == ShardState::Splitting {
            shard_table::abort_split(coord, shard_id, rec.lease_epoch)?;
        }

        let log_name = shard_log_name(shard_id);
        let cfg = LogConfig::new(rec.meta_pool_id, ProtectionSpec::Replicate { n: 3, w: 2 });
        let mut manifest_store = ShardLogManifestStore::new(coord, shard_id, rec.lease_epoch);
        let mut chunk_store = ShardLogChunkStore(store);
        let ttl_ms = lease_until_ms.saturating_sub(now_ms);
        let log_writer = LogWriter::open(
            &log_name,
            lfsnode_id,
            cfg,
            ttl_ms,
            now_ms,
            &mut manifest_store,
            &mut chunk_store,
        )
        .map_err(map_log_err)?;

        let mut engine = Self::replay_readonly_manifest(
            rec.shard_id,
            rec.root_inode,
            rec.meta_pool_id,
            rec.checkpoint_chunk,
            Some(log_writer.manifest()),
            rec.next_inode_lo,
            rec.next_inode_hi,
            store,
        )?;
        engine.leader_lfsnode = lfsnode_id;
        engine.lease_epoch = rec.lease_epoch;
        engine.log_writer = Some(log_writer);
        Self::finish_open_self_heal(&mut engine, coord, store)?;
        Ok(engine)
    }

    /// Open a read-only standby `ShardEngine` from `cnode` + `snode` without
    /// acquiring the shard lease.
    pub fn open_standby_readonly(
        shard_id: FsShardId,
        coord: &dyn CoordClient,
        store: &dyn ShardStore,
    ) -> Result<Self, FsError> {
        let _map = coord.get_map()?;
        let shards = shard_table::load_shard_table(coord);
        let Some(rec) = shards.get(&shard_id) else {
            return Err(FsError::InvalidState(format!("shard {shard_id} missing")));
        };
        if rec.state == ShardState::Dissolved {
            return Err(FsError::InvalidState(format!(
                "shard {shard_id} is dissolved"
            )));
        }
        let manifest = load_manifest_from_coord(coord, shard_id).map_err(map_log_err)?;
        Self::replay_readonly_manifest(
            rec.shard_id,
            rec.root_inode,
            rec.meta_pool_id,
            rec.checkpoint_chunk,
            manifest.as_ref(),
            rec.next_inode_lo,
            rec.next_inode_hi,
            store,
        )
    }

    /// Clone this read-only standby engine's metadata state (without `log_writer`).
    pub fn clone_readonly(&self) -> Self {
        Self {
            shard_id: self.shard_id,
            root_inode: self.root_inode,
            meta_pool_id: self.meta_pool_id,
            leader_lfsnode: self.leader_lfsnode,
            lease_epoch: self.lease_epoch,
            log_writer: None,
            applied_lsn: self.applied_lsn,
            next_inode: self.next_inode,
            inode_hi: self.inode_hi,
            inodes: self.inodes.clone(),
            dir_entries: self.dir_entries.clone(),
        }
    }

    /// Delta-replay WAL records starting from `self.applied_lsn` against a
    /// warm standby engine. Returns `Ok(true)` if delta-replay succeeded or
    /// `Ok(false)` if the log was trimmed past `self.applied_lsn` and the
    /// caller must fall back to a full reload.
    pub fn delta_replay_standby(
        &mut self,
        manifest: Option<&LogManifest>,
        store: &dyn ShardStore,
    ) -> Result<bool, FsError> {
        let Some(m) = manifest else {
            return Ok(true);
        };
        if self.applied_lsn < m.trimmed_lsn {
            return Ok(false);
        }
        let static_manifest = StaticManifestStore(m);
        let reader = LogReader::open(&m.log_name, DEFAULT_MAX_RPC_BYTES, &static_manifest)
            .map_err(map_log_err)?;
        let chunk_store = ShardLogChunkStore(store);
        let records = reader
            .read_from(self.applied_lsn, usize::MAX, &chunk_store)
            .map_err(map_log_err)?;
        let mut max_epoch = self.lease_epoch;
        for rec in records {
            if rec.epoch < max_epoch || rec.lsn < self.applied_lsn {
                continue;
            }
            max_epoch = rec.epoch;
            let op: WalOp = morze_lfs_proto::disk_codec::decode_wal_op_packed(&rec.payload)
                .map_err(FsError::Corrupt)?;
            self.apply_op(&op)?;
            self.applied_lsn = rec.lsn + 1;
        }
        self.lease_epoch = max_epoch;
        Ok(true)
    }

    /// Promote a warm standby `ShardEngine` to active leader by acquiring the
    /// shard lease, opening the `LogWriter`, and delta-replaying any WAL
    /// records written after `standby.applied_lsn`.
    pub fn promote_standby(
        mut standby: Self,
        lfsnode_id: NodeId,
        lease_until_ms: u64,
        now_ms: u64,
        coord: &dyn CoordClient,
        store: &dyn ShardStore,
    ) -> Result<Self, FsError> {
        let shard_id = standby.shard_id;
        let rec = shard_table::acquire_shard_lease(
            coord,
            shard_id,
            lfsnode_id,
            lease_until_ms,
            now_ms,
        )?;
        if rec.state == ShardState::Splitting {
            shard_table::abort_split(coord, shard_id, rec.lease_epoch)?;
        }

        let log_name = shard_log_name(shard_id);
        let cfg = LogConfig::new(rec.meta_pool_id, ProtectionSpec::Replicate { n: 3, w: 2 });
        let mut manifest_store = ShardLogManifestStore::new(coord, shard_id, rec.lease_epoch);
        let mut chunk_store = ShardLogChunkStore(store);
        let ttl_ms = lease_until_ms.saturating_sub(now_ms);
        let log_writer = LogWriter::open(
            &log_name,
            lfsnode_id,
            cfg,
            ttl_ms,
            now_ms,
            &mut manifest_store,
            &mut chunk_store,
        )
        .map_err(map_log_err)?;

        let manifest = log_writer.manifest();
        if standby.delta_replay_standby(Some(manifest), store)? {
            standby.leader_lfsnode = lfsnode_id;
            standby.lease_epoch = rec.lease_epoch;
            standby.log_writer = Some(log_writer);
            Self::finish_open_self_heal(&mut standby, coord, store)?;
            Ok(standby)
        } else {
            let mut engine = Self::replay_readonly_manifest(
                rec.shard_id,
                rec.root_inode,
                rec.meta_pool_id,
                rec.checkpoint_chunk,
                Some(manifest),
                rec.next_inode_lo,
                rec.next_inode_hi,
                store,
            )?;
            engine.leader_lfsnode = lfsnode_id;
            engine.lease_epoch = rec.lease_epoch;
            engine.log_writer = Some(log_writer);
            Self::finish_open_self_heal(&mut engine, coord, store)?;
            Ok(engine)
        }
    }

    fn finish_open_self_heal(
        engine: &mut Self,
        coord: &dyn CoordClient,
        store: &dyn ShardStore,
    ) -> Result<(), FsError> {
        let shard_id = engine.shard_id;
        let _post_map = coord.get_map()?;
        let all_shards = shard_table::load_shard_table(coord);
        for child_rec in all_shards.values() {
            if child_rec.parent_shard != Some(shard_id) {
                continue;
            }
            if child_rec.state == ShardState::Active
                && engine.inodes.contains_key(&child_rec.root_inode)
            {
                if let Some((parent_dir, name)) =
                    engine.dir_entries.iter().find_map(|(k, v)| match v {
                        DirEntry::Inode(id) if *id == child_rec.root_inode => Some(k.clone()),
                        _ => None,
                    })
                {
                    let (sub_inodes, _) = engine.collect_subtree(child_rec.root_inode);
                    let removed_ids: Vec<InodeId> = sub_inodes.iter().map(|n| n.id).collect();
                    engine.commit_wal(
                        WalOp::InstallDelegation {
                            parent: parent_dir,
                            name,
                            child_shard: child_rec.shard_id,
                            child_root_inode: child_rec.root_inode,
                            removed_inodes: removed_ids,
                        },
                        store,
                    )?;
                }
            } else if child_rec.state == ShardState::Merging
                && engine.inodes.contains_key(&child_rec.root_inode)
            {
                let chunks_to_gc = split_merge::collect_shard_meta_chunks_to_gc(
                    coord,
                    child_rec.shard_id,
                    child_rec.checkpoint_chunk,
                );
                shard_table::commit_merge(
                    coord,
                    child_rec.shard_id,
                    engine.shard_id,
                    engine.lease_epoch,
                )?;
                for chunk in chunks_to_gc {
                    let _ = store.delete_chunk(engine.meta_pool_id, chunk);
                }
            }
        }
        Ok(())
    }

    /// Replay a shard's checkpoint + `morze-log` manifest read-only.
    #[allow(clippy::too_many_arguments)]
    pub fn replay_readonly_manifest(
        shard_id: FsShardId,
        root_inode: InodeId,
        meta_pool_id: PoolId,
        checkpoint_chunk: Option<ChunkId>,
        manifest: Option<&LogManifest>,
        default_next_inode: InodeId,
        default_inode_hi: InodeId,
        store: &dyn ShardStore,
    ) -> Result<Self, FsError> {
        let mut engine = if let Some(ckpt_id) = checkpoint_chunk {
            let bytes = store.get_chunk(meta_pool_id, ckpt_id)?;
            let ckpt = decode_checkpoint(&bytes)?;
            Self {
                shard_id: ckpt.shard_id,
                root_inode: ckpt.root_inode,
                meta_pool_id,
                leader_lfsnode: 0,
                lease_epoch: 0,
                log_writer: None,
                applied_lsn: ckpt.applied_lsn,
                next_inode: ckpt.next_inode,
                inode_hi: ckpt.inode_hi,
                inodes: ckpt.inodes,
                dir_entries: ckpt.dir_entries.into_iter().collect(),
            }
        } else {
            let mut inodes = BTreeMap::new();
            inodes.insert(
                root_inode,
                Inode::new_dir(root_inode, None, InodeMeta::new(0, 0, 0o755, 0), None),
            );
            Self {
                shard_id,
                root_inode,
                meta_pool_id,
                leader_lfsnode: 0,
                lease_epoch: 0,
                log_writer: None,
                applied_lsn: 0,
                next_inode: default_next_inode,
                inode_hi: default_inode_hi,
                inodes,
                dir_entries: BTreeMap::new(),
            }
        };

        if let Some(m) = manifest {
            let start_lsn = engine.applied_lsn.max(m.trimmed_lsn);
            let static_manifest = StaticManifestStore(m);
            let reader = LogReader::open(&m.log_name, DEFAULT_MAX_RPC_BYTES, &static_manifest)
                .map_err(map_log_err)?;
            let chunk_store = ShardLogChunkStore(store);
            let records = reader
                .read_from(start_lsn, usize::MAX, &chunk_store)
                .map_err(map_log_err)?;
            let mut max_epoch = 0u64;
            for rec in records {
                if rec.epoch < max_epoch || rec.lsn < engine.applied_lsn {
                    continue;
                }
                max_epoch = rec.epoch;
                let op: WalOp = morze_lfs_proto::disk_codec::decode_wal_op_packed(&rec.payload)
                    .map_err(FsError::Corrupt)?;
                engine.apply_op(&op)?;
                engine.applied_lsn = rec.lsn + 1;
            }
            engine.lease_epoch = max_epoch;
        }
        Ok(engine)
    }

    /// Return unshared `ChunkId`s from `extents` that are safe to delete immediately.
    pub fn unshared_chunk_ids(extents: &[FileExtent]) -> Vec<ChunkId> {
        extents
            .iter()
            .filter(|e| !e.shared)
            .map(|e| e.chunk_id)
            .collect()
    }

    fn alloc_inode(&mut self) -> Result<InodeId, FsError> {
        if self.next_inode >= self.inode_hi {
            return Err(FsError::InodeRangeExhausted(self.shard_id));
        }
        let id = self.next_inode;
        self.next_inode += 1;
        Ok(id)
    }

    pub(crate) fn commit_wal(&mut self, op: WalOp, store: &dyn ShardStore) -> Result<u64, FsError> {
        let encoded = morze_lfs_proto::disk_codec::encode_wal_op_packed(&op)
            .map_err(FsError::Corrupt)?;
        let writer = self
            .log_writer
            .as_mut()
            .ok_or_else(|| FsError::InvalidState("shard log_writer is not open".into()))?;
        let mut manifest_store = NoopManifestStore;
        let mut chunk_store = ShardLogChunkStore(store);
        let lsn = writer
            .append(&encoded, &mut manifest_store, &mut chunk_store)
            .map_err(map_log_err)?;
        self.apply_op(&op)?;
        self.applied_lsn = lsn + 1;
        Ok(self.applied_lsn)
    }

    pub fn lookup(&self, parent: InodeId, name: &str) -> Result<InodeId, FsError> {
        match self.dir_entries.get(&(parent, name.to_string())) {
            Some(DirEntry::Inode(id)) => Ok(*id),
            Some(DirEntry::Delegation {
                child_shard,
                child_root_inode,
            }) => Err(FsError::Delegated {
                parent,
                name: name.to_string(),
                child_shard: *child_shard,
                child_root_inode: *child_root_inode,
            }),
            None => Err(FsError::NotFound {
                parent,
                name: name.to_string(),
            }),
        }
    }

    pub fn stat(&self, inode: InodeId) -> Result<&Inode, FsError> {
        self.inodes.get(&inode).ok_or(FsError::InodeNotFound(inode))
    }

    pub fn readdir(&self, dir: InodeId) -> Result<Vec<(String, DirEntry)>, FsError> {
        let node = self.stat(dir)?;
        if node.kind != InodeKind::Dir {
            return Err(FsError::NotADir(dir));
        }
        Ok(self
            .dir_entries
            .range((dir, String::new())..)
            .take_while(|((p, _), _)| *p == dir)
            .map(|((_, name), entry)| (name.clone(), entry.clone()))
            .collect())
    }

    #[allow(clippy::type_complexity)]
    pub fn readdir_page(
        &self,
        dir: InodeId,
        cursor: &str,
        limit: u32,
    ) -> Result<(Vec<(String, DirEntry)>, bool, String), FsError> {
        let node = self.stat(dir)?;
        if node.kind != InodeKind::Dir {
            return Err(FsError::NotADir(dir));
        }
        let page_cap = if limit == 0 {
            crate::wire::READDIR_DEFAULT_LIMIT
        } else {
            limit.clamp(1, crate::wire::READDIR_MAX_LIMIT)
        } as usize;
        let start = if cursor.is_empty() {
            std::ops::Bound::Included((dir, String::new()))
        } else {
            std::ops::Bound::Excluded((dir, cursor.to_string()))
        };
        let mut entries: Vec<(String, DirEntry)> = self
            .dir_entries
            .range((start, std::ops::Bound::Unbounded))
            .take_while(|((p, _), _)| *p == dir)
            .take(page_cap + 1)
            .map(|((_, name), entry)| (name.clone(), entry.clone()))
            .collect();
        let has_more = entries.len() > page_cap;
        if has_more {
            entries.truncate(page_cap);
        }
        let next_cursor = if has_more {
            entries
                .last()
                .map(|(name, _)| name.clone())
                .unwrap_or_default()
        } else {
            String::new()
        };
        Ok((entries, has_more, next_cursor))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn mkdir(
        &mut self,
        parent: InodeId,
        name: &str,
        uid: u32,
        gid: u32,
        mode: u16,
        settings: Option<DirSettings>,
        now_ms: u64,
        store: &dyn ShardStore,
    ) -> Result<InodeId, FsError> {
        let p = self.stat(parent)?;
        if p.kind != InodeKind::Dir {
            return Err(FsError::NotADir(parent));
        }
        if self.dir_entries.contains_key(&(parent, name.to_string())) {
            return Err(FsError::AlreadyExists {
                parent,
                name: name.to_string(),
            });
        }
        let prev_next = self.next_inode;
        let inode = self.alloc_inode()?;
        let op = WalOp::Mkdir {
            parent,
            name: name.to_string(),
            inode,
            meta: InodeMeta::new(uid, gid, mode, now_ms),
            settings,
        };
        if let Err(e) = self.commit_wal(op, store) {
            self.next_inode = prev_next;
            return Err(e);
        }
        Ok(inode)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create(
        &mut self,
        parent: InodeId,
        name: &str,
        uid: u32,
        gid: u32,
        mode: u16,
        settings: Option<DirSettings>,
        now_ms: u64,
        store: &dyn ShardStore,
    ) -> Result<InodeId, FsError> {
        let p = self.stat(parent)?;
        if p.kind != InodeKind::Dir {
            return Err(FsError::NotADir(parent));
        }
        if self.dir_entries.contains_key(&(parent, name.to_string())) {
            return Err(FsError::AlreadyExists {
                parent,
                name: name.to_string(),
            });
        }
        let prev_next = self.next_inode;
        let inode = self.alloc_inode()?;
        let op = WalOp::Create {
            parent,
            name: name.to_string(),
            inode,
            meta: InodeMeta::new(uid, gid, mode, now_ms),
            settings,
        };
        if let Err(e) = self.commit_wal(op, store) {
            self.next_inode = prev_next;
            return Err(e);
        }
        Ok(inode)
    }

    pub fn unlink(
        &mut self,
        parent: InodeId,
        name: &str,
        store: &dyn ShardStore,
    ) -> Result<InodeId, FsError> {
        let inode = self.lookup(parent, name)?;
        let node = self.stat(inode)?;
        if node.kind != InodeKind::File {
            return Err(FsError::NotAFile(inode));
        }
        self.commit_wal(
            WalOp::Unlink {
                parent,
                name: name.to_string(),
                inode,
            },
            store,
        )?;
        Ok(inode)
    }

    pub fn rmdir(
        &mut self,
        parent: InodeId,
        name: &str,
        store: &dyn ShardStore,
    ) -> Result<InodeId, FsError> {
        let inode = self.lookup(parent, name)?;
        let node = self.stat(inode)?;
        if node.kind != InodeKind::Dir {
            return Err(FsError::NotADir(inode));
        }
        let has_children = self
            .dir_entries
            .range((inode, String::new())..)
            .take_while(|((p, _), _)| *p == inode)
            .next()
            .is_some();
        if has_children {
            return Err(FsError::DirNotEmpty(inode));
        }
        self.commit_wal(
            WalOp::Rmdir {
                parent,
                name: name.to_string(),
                inode,
            },
            store,
        )?;
        Ok(inode)
    }

    pub fn rename(
        &mut self,
        src_parent: InodeId,
        src_name: &str,
        dst_parent: InodeId,
        dst_name: &str,
        now_ms: u64,
        store: &dyn ShardStore,
    ) -> Result<Vec<FileExtent>, FsError> {
        let inode = self.lookup(src_parent, src_name)?;
        let dst = self.stat(dst_parent)?;
        if dst.kind != InodeKind::Dir {
            return Err(FsError::NotADir(dst_parent));
        }
        if src_parent == dst_parent && src_name == dst_name {
            return Ok(Vec::new());
        }
        let replaced_inode = match self.dir_entries.get(&(dst_parent, dst_name.to_string())) {
            None => None,
            Some(DirEntry::Inode(existing_id)) if *existing_id == inode => {
                // Same-inode hardlink rename: unlink src and decrement nlink without deleting.
                self.commit_wal(
                    WalOp::Rename {
                        src_parent,
                        src_name: src_name.to_string(),
                        dst_parent,
                        dst_name: dst_name.to_string(),
                        inode,
                        now_ms,
                        replaced_inode: None,
                    },
                    store,
                )?;
                return Ok(Vec::new());
            }
            Some(DirEntry::Inode(existing_id))
                if self.stat(inode)?.kind == InodeKind::File
                    && self.stat(*existing_id)?.kind == InodeKind::File =>
            {
                Some(*existing_id)
            }
            Some(_) => {
                return Err(FsError::AlreadyExists {
                    parent: dst_parent,
                    name: dst_name.to_string(),
                });
            }
        };
        if self.stat(inode)?.kind == InodeKind::Dir {
            let mut cur = Some(dst_parent);
            while let Some(id) = cur {
                if id == inode {
                    return Err(FsError::InvalidState(
                        "cannot rename directory into its own subtree".into(),
                    ));
                }
                cur = self.inodes.get(&id).and_then(|n| n.parent);
            }
        }
        let replaced_extents = replaced_inode
            .and_then(|id| self.inodes.get(&id))
            .filter(|n| n.nlink <= 1)
            .map(|n| n.extents.iter().filter(|e| !e.shared).cloned().collect())
            .unwrap_or_default();
        self.commit_wal(
            WalOp::Rename {
                src_parent,
                src_name: src_name.to_string(),
                dst_parent,
                dst_name: dst_name.to_string(),
                inode,
                now_ms,
                replaced_inode,
            },
            store,
        )?;
        Ok(replaced_extents)
    }
}
