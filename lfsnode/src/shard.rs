//! Sans-IO `ShardEngine` state machine driving one metadata shard.
//!
//! All mutations are durably appended to the active per-`lease_epoch` WAL chunk
//! via `ShardStore::append_chunk` before advancing in-memory state.

use std::collections::BTreeMap;

use cnode::{ChunkId, NodeId, PoolId, ProtectionSpec};
use morze_log::{
    AppendOutcome, LogChunkStore, LogConfig, LogError, LogManifest, LogManifestStore, LogReader,
    LogWriter, DEFAULT_MAX_RPC_BYTES,
};

use crate::log_bridge::{
    load_manifest_from_coord, shard_log_name, ShardLogChunkStore, ShardLogManifestStore,
};
use crate::model::{
    DirEntry, DirSettings, FileExtent, FsError, Inode, InodeKind, InodeMeta, ResolvedDirSettings,
};
use crate::shard_table::{self, FsShardId, InodeId, ShardState};
use crate::traits::{CoordClient, ShardStore};
use crate::wal::{ShardCheckpoint, WalOp};

fn map_log_err(err: LogError) -> FsError {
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
    /// WAL (sealing prior unsealed segments and reconciling torn tails), load
    /// the latest checkpoint chunk if present, and replay WAL records.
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
        if standby.applied_lsn >= manifest.trimmed_lsn {
            let static_manifest = StaticManifestStore(manifest);
            let reader = LogReader::open(&manifest.log_name, DEFAULT_MAX_RPC_BYTES, &static_manifest)
                .map_err(map_log_err)?;
            let chunk_store = ShardLogChunkStore(store);
            let records = reader
                .read_from(standby.applied_lsn, usize::MAX, &chunk_store)
                .map_err(map_log_err)?;
            let mut max_epoch = standby.lease_epoch;
            for rec in records {
                if rec.epoch < max_epoch {
                    continue;
                }
                if rec.lsn < standby.applied_lsn {
                    continue;
                }
                max_epoch = rec.epoch;
                let op: WalOp = crate::disk_codec::decode_wal_op_packed(&rec.payload)?;
                standby.apply_op(&op)?;
                standby.applied_lsn = rec.lsn + 1;
            }
            standby.leader_lfsnode = lfsnode_id;
            standby.lease_epoch = rec.lease_epoch;
            standby.log_writer = Some(log_writer);
            Self::finish_open_self_heal(&mut standby, coord, store)?;
            return Ok(standby);
        }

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

    fn finish_open_self_heal(
        engine: &mut Self,
        coord: &dyn CoordClient,
        store: &dyn ShardStore,
    ) -> Result<(), FsError> {
        let shard_id = engine.shard_id;
        // Self-heal split/merge crash windows for children owned by this parent:
        // 1. Split window: `commit_split` created an Active child shard, but parent
        //    crashed before committing `InstallDelegation`. Finish installing it.
        // 2. Merge window: parent committed `RemoveDelegationAndImport`, but crashed
        //    before `commit_merge` marked the child `Dissolved`. Finish committing it.
        let _post_map = coord.get_map()?;
        let all_shards = shard_table::load_shard_table(coord);
        for child_rec in all_shards.values() {
            if child_rec.parent_shard != Some(shard_id) {
                continue;
            }
            if child_rec.state == ShardState::Active
                && engine.inodes.contains_key(&child_rec.root_inode)
            {
                if let Some((parent_dir, name)) = engine
                    .dir_entries
                    .iter()
                    .find_map(|(k, v)| match v {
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
                let mut chunks_to_gc = Vec::new();
                if let Ok(Some(child_manifest)) =
                    load_manifest_from_coord(coord, child_rec.shard_id)
                {
                    for seg in child_manifest.segments {
                        chunks_to_gc.push(seg.chunk_id);
                    }
                }
                if let Some(c) = child_rec.checkpoint_chunk {
                    chunks_to_gc.push(c);
                }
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

    /// Replay a shard's checkpoint + `morze-log` manifest read-only (used by
    /// `open_from_store` and `fsck`).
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
            let ckpt = ShardCheckpoint::decode(&bytes)?;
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
                if rec.epoch < max_epoch {
                    continue;
                }
                if rec.lsn < engine.applied_lsn {
                    continue;
                }
                max_epoch = rec.epoch;
                let op: WalOp = crate::disk_codec::decode_wal_op_packed(&rec.payload)?;
                engine.apply_op(&op)?;
                engine.applied_lsn = rec.lsn + 1;
            }
        }
        Ok(engine)
    }

    fn alloc_inode(&mut self) -> Result<InodeId, FsError> {
        if self.next_inode >= self.inode_hi {
            return Err(FsError::InodeRangeExhausted(self.shard_id));
        }
        let id = self.next_inode;
        self.next_inode += 1;
        Ok(id)
    }

    fn commit_wal(&mut self, op: WalOp, store: &dyn ShardStore) -> Result<u64, FsError> {
        let encoded = crate::disk_codec::encode_wal_op_packed(&op)?;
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

    fn apply_op(&mut self, op: &WalOp) -> Result<(), FsError> {
        match op {
            WalOp::Mkdir {
                parent,
                name,
                inode,
                meta,
                settings,
            } => {
                self.inodes.insert(
                    *inode,
                    Inode::new_dir(*inode, Some(*parent), meta.clone(), settings.clone()),
                );
                self.dir_entries
                    .insert((*parent, name.clone()), DirEntry::Inode(*inode));
                if *inode >= self.next_inode {
                    self.next_inode = inode + 1;
                }
            }
            WalOp::Create {
                parent,
                name,
                inode,
                meta,
                settings,
            } => {
                self.inodes.insert(
                    *inode,
                    Inode::new_file(*inode, *parent, meta.clone(), settings.clone()),
                );
                self.dir_entries
                    .insert((*parent, name.clone()), DirEntry::Inode(*inode));
                if *inode >= self.next_inode {
                    self.next_inode = inode + 1;
                }
            }
            WalOp::Unlink {
                parent,
                name,
                inode,
            } => {
                self.dir_entries.remove(&(*parent, name.clone()));
                self.inodes.remove(inode);
            }
            WalOp::Rmdir {
                parent,
                name,
                inode,
            } => {
                self.dir_entries.remove(&(*parent, name.clone()));
                self.inodes.remove(inode);
            }
            WalOp::Rename {
                src_parent,
                src_name,
                dst_parent,
                dst_name,
                inode,
                now_ms,
                replaced_inode,
            } => {
                if let Some(old) = replaced_inode {
                    self.inodes.remove(old);
                }
                self.dir_entries.remove(&(*src_parent, src_name.clone()));
                self.dir_entries
                    .insert((*dst_parent, dst_name.clone()), DirEntry::Inode(*inode));
                if let Some(node) = self.inodes.get_mut(inode) {
                    node.parent = Some(*dst_parent);
                    node.meta.ctime_ms = *now_ms;
                }
            }
            WalOp::SetPerms {
                inode,
                uid,
                gid,
                mode,
                now_ms,
            } => {
                if let Some(node) = self.inodes.get_mut(inode) {
                    node.meta.uid = *uid;
                    node.meta.gid = *gid;
                    node.meta.mode = *mode;
                    node.meta.ctime_ms = *now_ms;
                }
            }
            WalOp::SetDirSettings {
                inode,
                settings,
                now_ms,
            } => {
                if let Some(node) = self.inodes.get_mut(inode) {
                    node.settings = Some(settings.clone());
                    node.meta.ctime_ms = *now_ms;
                }
            }
            WalOp::CommitRollingAppend {
                inode,
                extent,
                new_size,
                now_ms,
            } => {
                if let Some(node) = self.inodes.get_mut(inode) {
                    if let Some(prev) = node.extents.last_mut() {
                        prev.sealed = true;
                    }
                    node.extents.push(extent.clone());
                    node.meta.size = *new_size;
                    node.meta.mtime_ms = *now_ms;
                }
            }
            WalOp::CommitTailAppend {
                inode,
                new_tail_len,
                new_size,
                now_ms,
            } => {
                if let Some(node) = self.inodes.get_mut(inode) {
                    if let Some(tail) = node.extents.last_mut() {
                        tail.len = *new_tail_len;
                    }
                    node.meta.size = *new_size;
                    node.meta.mtime_ms = *now_ms;
                }
            }
            WalOp::SealFile { inode, now_ms } => {
                if let Some(node) = self.inodes.get_mut(inode) {
                    if let Some(tail) = node.extents.last_mut() {
                        tail.sealed = true;
                    }
                    node.meta.ctime_ms = *now_ms;
                }
            }
            WalOp::ReplaceExtents {
                inode,
                expected_extents_len: _,
                new_extents,
                now_ms,
            } => {
                if let Some(node) = self.inodes.get_mut(inode) {
                    node.extents = new_extents.clone();
                    node.meta.ctime_ms = *now_ms;
                }
            }
            WalOp::InstallDelegation {
                parent,
                name,
                child_shard,
                child_root_inode,
                removed_inodes,
            } => {
                for id in removed_inodes {
                    self.inodes.remove(id);
                    self.dir_entries.retain(|(p, _), _| p != id);
                }
                self.dir_entries.insert(
                    (*parent, name.clone()),
                    DirEntry::Delegation {
                        child_shard: *child_shard,
                        child_root_inode: *child_root_inode,
                    },
                );
            }
            WalOp::RemoveDelegationAndImport {
                parent,
                name,
                inodes,
                dir_entries,
            } => {
                for node in inodes {
                    self.inodes.insert(node.id, node.clone());
                }
                for (k, v) in dir_entries {
                    self.dir_entries.insert(k.clone(), v.clone());
                }
                if let Some(root) = inodes.iter().find(|n| n.parent.is_none()) {
                    self.dir_entries
                        .insert((*parent, name.clone()), DirEntry::Inode(root.id));
                    if let Some(r) = self.inodes.get_mut(&root.id) {
                        r.parent = Some(*parent);
                    }
                } else {
                    self.dir_entries.remove(&(*parent, name.clone()));
                }
            }
        }
        Ok(())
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
        if self.dir_entries.keys().any(|(p, _)| *p == inode) {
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
        let replaced_inode = match self
            .dir_entries
            .get(&(dst_parent, dst_name.to_string()))
        {
            None => None,
            Some(DirEntry::Inode(existing_id))
                if *existing_id != inode
                    && self.stat(inode)?.kind == InodeKind::File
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
        // Prevent directory cycles (moving a directory into itself or a descendant).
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
            .map(|n| n.extents.clone())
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

    pub fn set_perms(
        &mut self,
        inode: InodeId,
        uid: u32,
        gid: u32,
        mode: u16,
        now_ms: u64,
        store: &dyn ShardStore,
    ) -> Result<(), FsError> {
        let _ = self.stat(inode)?;
        self.commit_wal(
            WalOp::SetPerms {
                inode,
                uid,
                gid,
                mode,
                now_ms,
            },
            store,
        )?;
        Ok(())
    }

    pub fn set_dir_settings(
        &mut self,
        inode: InodeId,
        settings: DirSettings,
        now_ms: u64,
        store: &dyn ShardStore,
    ) -> Result<(), FsError> {
        let _ = self.stat(inode)?;
        self.commit_wal(
            WalOp::SetDirSettings {
                inode,
                settings,
                now_ms,
            },
            store,
        )?;
        Ok(())
    }

    /// Resolve effective `DirSettings` by merging fields from root down to `inode`.
    /// `default_protection` defaults to `r=3` when unset across all ancestors.
    pub fn get_dir_settings(&self, inode: InodeId) -> Result<ResolvedDirSettings, FsError> {
        let mut chain = Vec::new();
        let mut cur = Some(inode);
        while let Some(id) = cur {
            let node = self.stat(id)?;
            if let Some(ref s) = node.settings {
                chain.push(s);
            }
            cur = node.parent;
        }
        let mut resolved = ResolvedDirSettings::default();
        for s in chain.into_iter().rev() {
            resolved.merge_over(s);
        }
        Ok(resolved)
    }

    pub fn commit_rolling_append(
        &mut self,
        inode: InodeId,
        extent: FileExtent,
        now_ms: u64,
        store: &dyn ShardStore,
    ) -> Result<u64, FsError> {
        let node = self.stat(inode)?;
        if node.kind != InodeKind::File {
            return Err(FsError::NotAFile(inode));
        }
        if extent.file_offset != node.meta.size {
            return Err(FsError::InvalidAppendOffset {
                expected: node.meta.size,
                got: extent.file_offset,
            });
        }
        let new_size = node.meta.size + extent.len;
        self.commit_wal(
            WalOp::CommitRollingAppend {
                inode,
                extent,
                new_size,
                now_ms,
            },
            store,
        )?;
        Ok(new_size)
    }

    pub fn commit_tail_append(
        &mut self,
        inode: InodeId,
        expected_offset: u64,
        added_len: u64,
        now_ms: u64,
        store: &dyn ShardStore,
    ) -> Result<u64, FsError> {
        let node = self.stat(inode)?;
        if node.kind != InodeKind::File {
            return Err(FsError::NotAFile(inode));
        }
        if expected_offset != node.meta.size {
            return Err(FsError::InvalidAppendOffset {
                expected: node.meta.size,
                got: expected_offset,
            });
        }
        let tail = node.extents.last().ok_or(FsError::TailSealed(inode))?;
        if tail.sealed {
            return Err(FsError::TailSealed(inode));
        }
        let new_tail_len = tail.len + added_len;
        let new_size = node.meta.size + added_len;
        self.commit_wal(
            WalOp::CommitTailAppend {
                inode,
                new_tail_len,
                new_size,
                now_ms,
            },
            store,
        )?;
        Ok(new_size)
    }

    pub fn seal_file(
        &mut self,
        inode: InodeId,
        now_ms: u64,
        store: &dyn ShardStore,
    ) -> Result<(), FsError> {
        let node = self.stat(inode)?;
        if node.kind != InodeKind::File {
            return Err(FsError::NotAFile(inode));
        }
        self.commit_wal(WalOp::SealFile { inode, now_ms }, store)?;
        Ok(())
    }

    /// Atomically replace all extents of a sealed file and return the replaced
    /// extents so the caller can delete their backing chunks post-commit.
    pub fn replace_extents(
        &mut self,
        inode: InodeId,
        expected_extents_len: usize,
        new_extents: Vec<FileExtent>,
        now_ms: u64,
        store: &dyn ShardStore,
    ) -> Result<Vec<FileExtent>, FsError> {
        let node = self.stat(inode)?;
        if node.kind != InodeKind::File {
            return Err(FsError::NotAFile(inode));
        }
        if node.extents.iter().any(|e| !e.sealed) {
            return Err(FsError::InvalidState(format!(
                "cannot replace extents on inode {inode}: unsealed extent present"
            )));
        }
        if node.extents.len() != expected_extents_len {
            return Err(FsError::InvalidState(format!(
                "extent count mismatch on inode {inode}: expected {expected_extents_len}, got {}",
                node.extents.len()
            )));
        }
        let old_extents = node.extents.clone();
        self.commit_wal(
            WalOp::ReplaceExtents {
                inode,
                expected_extents_len,
                new_extents,
                now_ms,
            },
            store,
        )?;
        Ok(old_extents)
    }

    /// Seal the active WAL segment (best-effort when rolling away from a
    /// degraded segment whose quorum is unavailable) and roll to a new segment
    /// in `cnode` KV.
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
        store.put_chunk(self.meta_pool_id, checkpoint_chunk, &ckpt.encode()?)?;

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
    fn collect_subtree(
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
            &child_ckpt.encode()?,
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

    /// Child step of merge/dissolve: mark `Merging` in `cnode` and export final snapshot.
    pub fn prepare_merge(
        &self,
        parent_shard: FsShardId,
        coord: &dyn CoordClient,
    ) -> Result<SubtreeSnapshot, FsError> {
        shard_table::begin_merge(coord, self.shard_id, self.lease_epoch, parent_shard)?;
        let _map = coord.get_map()?;
        let shards = shard_table::load_shard_table(coord);
        let rec = shards
            .get(&self.shard_id)
            .ok_or_else(|| FsError::InvalidState(format!("shard {} missing", self.shard_id)))?;
        let mut chunks_to_gc = Vec::new();
        if let Ok(Some(manifest)) = load_manifest_from_coord(coord, self.shard_id) {
            for seg in manifest.segments {
                chunks_to_gc.push(seg.chunk_id);
            }
        }
        if let Some(c) = rec.checkpoint_chunk {
            chunks_to_gc.push(c);
        }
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

    /// Parent step of merge/dissolve: import child snapshot, mark child `Dissolved`,
    /// and GC the child shard's obsolete checkpoint and WAL chunks.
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
            // Idempotent retry: merge already completed on an earlier attempt.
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::collections::HashMap;

    use crate::model::FsProtectionSpec;
    use crate::traits::StoreError;
    use morze_log::codec::encode_into;
    use morze_log::SegmentMeta;

    #[derive(Default)]
    struct MemStore {
        chunks: RefCell<HashMap<(PoolId, ChunkId), Vec<u8>>>,
    }

    impl ShardStore for MemStore {
        fn put_chunk(
            &self,
            pool_id: PoolId,
            chunk_id: ChunkId,
            data: &[u8],
        ) -> Result<(), StoreError> {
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

    fn append_wal_frame(buf: &mut Vec<u8>, epoch: u64, lsn: u64, op: &WalOp) {
        let payload = crate::disk_codec::encode_wal_op_packed(op).unwrap();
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
            },
            new_size: 4096,
            now_ms: 2,
        };

        let mut seg0 = Vec::new();
        append_wal_frame(&mut seg0, 1, 0, &create_op);
        append_wal_frame(&mut seg0, 1, 1, &ext_op);

        // Segment 1 erroneously repeats LSN 1 with the same extent append.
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
        assert_eq!(
            inode.extents.len(),
            1,
            "duplicate LSN must not duplicate extent"
        );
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
        assert!(
            !engine.inodes.contains_key(&3),
            "stale-epoch zombie frame must be fenced at replay"
        );
    }

    #[test]
    fn readdir_page_paginates_across_multiple_pages() {
        let store = MemStore::default();
        let mut engine =
            ShardEngine::replay_readonly_manifest(0, 1, 1, None, None, 2, 100, &store).unwrap();
        let expected_names = ["a", "b", "c", "d", "e"];
        for (idx, name) in expected_names.iter().enumerate() {
            let id = 2 + idx as u64;
            let op = WalOp::Create {
                parent: 1,
                name: (*name).to_string(),
                inode: id,
                meta: InodeMeta::new(0, 0, 0o644, 1),
                settings: None,
            };
            engine.apply_op(&op).unwrap();
        }

        // Page through with limit=2 -> 3 pages (2, 2, 1).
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

        // Default limit=0 returns all 5 entries in a single page.
        let (all, more_all, cur_all) = engine.readdir_page(1, "", 0).unwrap();
        assert!(!more_all);
        assert_eq!(cur_all, "");
        assert_eq!(
            all.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(),
            expected_names
        );
    }

    #[derive(Default)]
    struct MemCoord {
        kvs: RefCell<BTreeMap<String, Vec<u8>>>,
    }

    impl CoordClient for MemCoord {
        fn get_map(&self) -> Result<cnode::ClusterMap, crate::traits::CoordError> {
            Ok(cnode::ClusterMap::new(0))
        }

        fn propose(&self, _cmd: cnode::CnodeCommand) -> Result<cnode::MapEpoch, crate::traits::CoordError> {
            Ok(0)
        }

        fn kv_get(&self, key: &str) -> Result<Option<cnode::KvEntry>, crate::traits::CoordError> {
            Ok(self.kvs.borrow().get(key).map(|v| cnode::KvEntry {
                value: v.clone(),
                version: 1,
                lease_key: None,
            }))
        }

        fn kv_list(
            &self,
            prefix: &str,
        ) -> Result<BTreeMap<String, cnode::KvEntry>, crate::traits::CoordError> {
            Ok(self
                .kvs
                .borrow()
                .iter()
                .filter(|(k, _)| k.starts_with(prefix))
                .map(|(k, v)| {
                    (
                        k.clone(),
                        cnode::KvEntry {
                            value: v.clone(),
                            version: 1,
                            lease_key: None,
                        },
                    )
                })
                .collect())
        }

        fn lease_get(
            &self,
            _key: &str,
        ) -> Result<Option<cnode::LeaseRecord>, crate::traits::CoordError> {
            Ok(None)
        }

        fn lease_list(
            &self,
            _prefix: &str,
        ) -> Result<BTreeMap<String, cnode::LeaseRecord>, crate::traits::CoordError> {
            Ok(BTreeMap::new())
        }
    }

    #[test]
    fn complete_merge_rejects_missing_or_mismatched_delegation_and_stale_lsn() {
        let store = MemStore::default();
        let coord = MemCoord::default();
        let child_rec = shard_table::FsShardRecord {
            shard_id: 2,
            root_inode: 10,
            parent_shard: Some(0),
            leader_lfsnode: Some(1),
            lease_epoch: 1,
            lease_until_ms: 1000,
            state: ShardState::Merging,
            meta_pool_id: 1,
            checkpoint_chunk: None,
            applied_lsn: 5,
            next_inode_lo: 11,
            next_inode_hi: 100,
        };
        coord.kvs.borrow_mut().insert(
            shard_table::shard_key(2),
            crate::disk_codec::encode_shard_record_packed(&child_rec).unwrap(),
        );

        let mut parent =
            ShardEngine::replay_readonly_manifest(0, 1, 1, None, None, 2, 100, &store).unwrap();
        let snap = SubtreeSnapshot {
            child_shard: 2,
            child_root_inode: 10,
            applied_lsn: 5,
            inodes: Vec::new(),
            dir_entries: Vec::new(),
            chunks_to_gc: Vec::new(),
        };

        // Missing delegation entry on parent must be rejected.
        let err = parent
            .complete_merge(1, "sub", snap.clone(), &coord, &store)
            .unwrap_err();
        assert!(matches!(err, FsError::InvalidState(_)));

        // Delegation pointing to a different child shard must be rejected.
        parent.dir_entries.insert(
            (1, "sub".into()),
            DirEntry::Delegation {
                child_shard: 99,
                child_root_inode: 10,
            },
        );
        let err = parent
            .complete_merge(1, "sub", snap.clone(), &coord, &store)
            .unwrap_err();
        assert!(matches!(err, FsError::InvalidState(_)));

        // Delegation matching child shard 2, but snapshot lsn < persisted lsn, must be rejected.
        parent.dir_entries.insert(
            (1, "sub".into()),
            DirEntry::Delegation {
                child_shard: 2,
                child_root_inode: 10,
            },
        );
        let stale_snap = SubtreeSnapshot {
            applied_lsn: 4,
            ..snap
        };
        let err = parent
            .complete_merge(1, "sub", stale_snap, &coord, &store)
            .unwrap_err();
        assert!(matches!(err, FsError::InvalidState(_)));
    }
}
