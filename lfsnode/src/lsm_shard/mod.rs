//! Lane-local `LsmShard` wrapper with bounded hot cache, EWMA heat tracker,
//! and double-buffered `AsyncSnodeClient` WAL group commit.

mod batch;
mod heat;
mod hot_cache;
mod ops;
#[cfg(test)]
mod tests;
mod wal_apply;

use std::collections::{BTreeMap, HashMap};

use cnode::ProtectionSpec;
use morze_log::PreparedAppend;
use morze_snode_client::AsyncSnodeOpId;

pub use batch::BatchFlushOutcome;
pub use heat::{
    select_child_shard_for_least_loaded_lane, HeatTracker, SplitCandidate,
    DEFAULT_HEAT_OPS_PER_SEC, DEFAULT_HEAT_SHARE_THRESHOLD, EWMA_HALF_LIFE_MS, HEAT_TRACKER_CAP,
    MERGE_HYSTERESIS_RATIO, SPLIT_COOLDOWN_MS,
};
pub use hot_cache::{HotCache, DEFAULT_HOT_CACHE_DIRENTS, DEFAULT_HOT_CACHE_INODES};
pub use wal_apply::{apply_wal_op, request_shard_id};

use crate::lsm_store::LsmMetadataStore;
use crate::model::{DirEntry, FsError, Inode};
use crate::shard::ShardEngine;
use crate::shard_table::{FsShardId, InodeId};
use crate::traits::{CoordClient, ShardStore};
use crate::wal::WalOp;
use crate::wire::FsResponse;

/// Lightweight RPC reply produced by [`LsmShard`] batch completion.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardReply {
    pub status: u16,
    pub payload: Vec<u8>,
}

impl ShardReply {
    pub fn ok(payload: Vec<u8>) -> Self {
        Self { status: 0, payload }
    }

    pub fn err(status: u16, msg: impl Into<String>) -> Self {
        Self {
            status,
            payload: msg.into().into_bytes(),
        }
    }

    pub fn is_ok(&self) -> bool {
        self.status == 0
    }
}

/// Origin of a pending RPC reply so completions route back either locally
/// or across an inter-lane forwarding ring.
#[derive(Clone, Copy, Debug)]
pub struct ReplyTarget {
    pub from_lane: Option<usize>,
    pub peer_key: u64,
    pub request_id: u64,
    pub client_req_id: u64,
    pub shard_id: FsShardId,
}

/// One validated metadata mutation awaiting or undergoing WAL group commit.
pub struct PendingMutation {
    pub op: WalOp,
    pub target: ReplyTarget,
    pub response: FsResponse,
    pub wal_bytes: Vec<u8>,
}

/// Active WAL group-commit batch currently in flight on `AsyncSnodeClient`.
pub struct InFlightBatch {
    pub op_id: AsyncSnodeOpId,
    pub mutations: Vec<PendingMutation>,
    pub prepared: PreparedAppend,
    pub retried: bool,
}

/// Result of completing or failing an in-flight WAL batch.
pub struct BatchOutcome {
    pub replies: Vec<(ReplyTarget, ShardReply)>,
    pub evict_shard: bool,
    pub lsm_mirror_errors: u64,
}

/// Lane-owned metadata shard combining `ShardEngine`, bounded `HotCache`,
/// `HeatTracker`, and double-buffered WAL group commit via `AsyncSnodeClient`.
pub struct LsmShard {
    pub engine: ShardEngine,
    pub hot_cache: HotCache,
    pub heat: HeatTracker,
    pub pending_batch: Option<InFlightBatch>,
    pub next_batch: Vec<PendingMutation>,
    pub lsm_mirror_errors: u64,
    pub lsm_degraded: bool,
    pub compact_inflight: bool,
    pub frozen: bool,
    pub merge_deadline_ms: u64,
    pub(crate) evicted_cold: bool,
    pub(crate) lsm: Option<LsmMetadataStore>,
    pub(crate) max_cached_inodes: Option<usize>,
    pub(crate) overlay_inodes: HashMap<InodeId, Option<Inode>>,
    pub(crate) overlay_dirents: HashMap<(InodeId, String), Option<DirEntry>>,
    pub(crate) virtual_next_inode: Option<InodeId>,
    pub(crate) wal_prot: ProtectionSpec,
    pub(crate) frame_buf: Vec<u8>,
    pub(crate) replies_buf: Vec<(ReplyTarget, ShardReply)>,
    pub(crate) inode_clock: Vec<InodeId>,
    pub(crate) inode_clock_hand: usize,
    pub(crate) inode_refs: HashMap<InodeId, bool>,
}

impl LsmShard {
    pub fn new(engine: ShardEngine) -> Self {
        Self {
            engine,
            hot_cache: HotCache::default(),
            heat: HeatTracker::default(),
            pending_batch: None,
            next_batch: Vec::new(),
            lsm_mirror_errors: 0,
            lsm_degraded: false,
            compact_inflight: false,
            frozen: false,
            merge_deadline_ms: 0,
            evicted_cold: false,
            lsm: None,
            max_cached_inodes: None,
            overlay_inodes: HashMap::new(),
            overlay_dirents: HashMap::new(),
            virtual_next_inode: None,
            wal_prot: ProtectionSpec::Replicate { n: 3, w: 2 },
            frame_buf: Vec::new(),
            replies_buf: Vec::new(),
            inode_clock: Vec::new(),
            inode_clock_hand: 0,
            inode_refs: HashMap::new(),
        }
    }

    pub fn with_lsm(mut self, lsm: LsmMetadataStore) -> Self {
        self.lsm = Some(lsm);
        self
    }

    /// Synchronize any committed `ShardEngine` state newer than `lsm_applied_lsn`
    /// into the attached `LsmMetadataStore` so failover never serves stale state.
    pub fn sync_lsm_from_engine(&mut self, store: &dyn ShardStore) -> Result<bool, FsError> {
        if self.evicted_cold {
            return Err(FsError::InvalidState(
                "cannot sync LSM mirror from partially evicted ShardEngine; hydrate first".into(),
            ));
        }
        let Some(ref mut lsm) = self.lsm else {
            return Ok(false);
        };
        lsm.replay_missing_from_engine(store, &self.engine)
    }

    /// Hydrate any cold-evicted inodes, extents, and dirents from the attached
    /// `LsmMetadataStore` into `self.engine` before subtree operations.
    pub fn hydrate_engine_from_lsm(&mut self, store: &dyn ShardStore) -> Result<(), FsError> {
        if self.lsm_degraded || self.max_cached_inodes.is_none() {
            return Ok(());
        }
        let Some(ref mut lsm) = self.lsm else {
            return Ok(());
        };
        lsm.load_snapshot_into(store, &mut self.engine)?;
        self.evicted_cold = false;
        Ok(())
    }

    /// Mirror a completed `SplitSubtree` into the attached `LsmMetadataStore`
    /// without degrading cold-LSM caching.
    pub fn mirror_split_to_lsm(
        &mut self,
        parent: InodeId,
        name: &str,
        child_shard: FsShardId,
        child_root_inode: InodeId,
        removed_inodes: &[Inode],
        removed_dirents: &[(InodeId, String)],
    ) -> Result<(), FsError> {
        let lsn = self.engine.applied_lsn;
        self.hot_cache.clear();
        self.clear_clock_state();
        self.overlay_inodes.clear();
        self.overlay_dirents.clear();
        self.virtual_next_inode = None;
        if let Some(ref mut lsm) = self.lsm {
            if !self.lsm_degraded {
                for node in removed_inodes {
                    lsm.delete_inode(node.id, lsn);
                    for idx in 0..node.extents.len() {
                        lsm.delete_extent(node.id, idx as u32, lsn);
                    }
                }
                for (p, n) in removed_dirents {
                    lsm.delete_dirent(*p, n, lsn);
                }
                lsm.put_dirent(
                    parent,
                    name,
                    &DirEntry::Delegation {
                        child_shard,
                        child_root_inode,
                    },
                    lsn,
                )?;
                lsm.put_applied_lsn(self.engine.applied_lsn, lsn);
            }
        }
        Ok(())
    }

    /// Mirror a completed `CompleteMerge` into the attached `LsmMetadataStore`
    /// without degrading cold-LSM caching.
    pub fn mirror_merge_to_lsm(
        &mut self,
        parent: InodeId,
        name: &str,
        inodes: &[Inode],
        dir_entries: &[((InodeId, String), DirEntry)],
    ) -> Result<(), FsError> {
        let lsn = self.engine.applied_lsn;
        self.hot_cache.clear();
        self.clear_clock_state();
        self.overlay_inodes.clear();
        self.overlay_dirents.clear();
        self.virtual_next_inode = None;
        if let Some(ref mut lsm) = self.lsm {
            if !self.lsm_degraded {
                for node in inodes {
                    lsm.put_inode(node, lsn)?;
                }
                if let Some(root) = inodes.iter().find(|n| n.parent.is_none()) {
                    if let Some(updated_root) = self.engine.inodes.get(&root.id) {
                        lsm.put_inode_header_only(updated_root, lsn)?;
                    }
                    lsm.put_dirent(parent, name, &DirEntry::Inode(root.id), lsn)?;
                } else {
                    lsm.delete_dirent(parent, name, lsn);
                }
                for ((p, n), entry) in dir_entries {
                    lsm.put_dirent(*p, n, entry, lsn)?;
                }
                lsm.put_applied_lsn(self.engine.applied_lsn, lsn);
            }
        }
        Ok(())
    }

    /// Invalidate the LSM view and hot cache after an out-of-band `engine`
    /// mutation (such as `split_subtree` or `complete_merge`).
    pub fn invalidate_lsm(&mut self) {
        self.hot_cache.clear();
        self.lsm = None;
        self.lsm_degraded = true;
        self.clear_clock_state();
        self.overlay_inodes.clear();
        self.overlay_dirents.clear();
        self.virtual_next_inode = None;
    }

    pub fn with_max_cached_inodes(mut self, cap: Option<usize>) -> Self {
        self.max_cached_inodes = cap;
        self
    }

    pub fn set_max_cached_inodes(&mut self, cap: Option<usize>) {
        self.max_cached_inodes = cap;
    }

    pub fn max_cached_inodes(&self) -> Option<usize> {
        self.max_cached_inodes
    }

    /// Reopen a shard backed by `LsmMetadataStore` without scanning the full keyspace.
    #[allow(clippy::too_many_arguments)]
    pub fn open_from_lsm(
        shard_id: FsShardId,
        root_inode: InodeId,
        meta_pool_id: cnode::PoolId,
        next_inode_lo: InodeId,
        next_inode_hi: InodeId,
        mut lsm: LsmMetadataStore,
        store: &dyn ShardStore,
    ) -> Result<Self, FsError> {
        let mut inodes = BTreeMap::new();
        if let Some(root) = lsm.get_inode(store, root_inode)? {
            inodes.insert(root_inode, root);
        } else {
            inodes.insert(
                root_inode,
                Inode::new_dir(root_inode, None, crate::model::InodeMeta::new(0, 0, 0o755, 0), None),
            );
        }
        let lsm_applied = lsm.load_applied_lsn(store)?;
        let applied_lsn = lsm.manifest().wal_checkpoint_lsn.max(lsm_applied);
        let engine = ShardEngine {
            shard_id,
            root_inode,
            meta_pool_id,
            leader_lfsnode: 0,
            lease_epoch: 0,
            log_writer: None,
            applied_lsn,
            next_inode: next_inode_lo,
            inode_hi: next_inode_hi,
            inodes,
            dir_entries: BTreeMap::new(),
        };
        Ok(Self::new(engine).with_lsm(lsm))
    }

    pub fn lsm_mut(&mut self) -> Option<&mut LsmMetadataStore> {
        self.lsm.as_mut()
    }

    pub fn lsm_should_flush(&self) -> bool {
        if self.lsm_degraded {
            return false;
        }
        self.lsm.as_ref().is_some_and(|l| l.should_flush())
    }

    pub fn lsm_needs_compaction(&self) -> bool {
        if self.lsm_degraded {
            return false;
        }
        self.lsm.as_ref().is_some_and(|l| l.needs_compaction())
    }

    pub fn flush_lsm_memtable_only(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
    ) -> Result<bool, FsError> {
        if self.lsm_degraded || self.compact_inflight {
            return Ok(false);
        }
        let Some(ref mut lsm) = self.lsm else {
            return Ok(false);
        };
        let flushed = lsm.flush_memtable_no_compact(store, coord, self.engine.lease_epoch)?;
        if flushed.is_some() {
            self.evict_cold_entries();
        }
        Ok(flushed.is_some())
    }

    pub fn flush_lsm_if_needed(
        &mut self,
        store: &dyn ShardStore,
        coord: &dyn CoordClient,
    ) -> Result<bool, FsError> {
        let Some(ref mut lsm) = self.lsm else {
            return Ok(false);
        };
        let flushed = lsm.flush_if_needed(store, coord, self.engine.lease_epoch)?;
        if flushed.is_some() {
            self.evict_cold_entries();
        }
        Ok(flushed.is_some())
    }

    pub fn evict_cold_entries(&mut self) -> usize {
        if self.lsm_degraded
            || self.has_pending_work()
            || self.lsm.as_ref().is_none_or(|l| l.memtable_len() > 0)
        {
            return 0;
        }
        let Some(cap) = self.max_cached_inodes else {
            return 0;
        };
        let root_id = self.engine.root_inode;
        let mut evicted_inodes = 0usize;
        if self.engine.inodes.len() > cap {
            if self.inode_clock.len() != self.engine.inodes.len()
                || self.inode_refs.len() != self.engine.inodes.len()
            {
                for &id in self.engine.inodes.keys() {
                    if let std::collections::hash_map::Entry::Vacant(e) = self.inode_refs.entry(id)
                    {
                        e.insert(false);
                        self.inode_clock.push(id);
                    }
                }
            }
            let mut budget = self.inode_clock.len().saturating_mul(2).saturating_add(1);
            while self.engine.inodes.len() > cap && !self.inode_clock.is_empty() && budget > 0 {
                budget -= 1;
                if self.inode_clock_hand >= self.inode_clock.len() {
                    self.inode_clock_hand = 0;
                }
                let id = self.inode_clock[self.inode_clock_hand];
                if !self.engine.inodes.contains_key(&id) {
                    self.inode_refs.remove(&id);
                    self.inode_clock.swap_remove(self.inode_clock_hand);
                    if self.inode_clock_hand >= self.inode_clock.len() {
                        self.inode_clock_hand = 0;
                    }
                    continue;
                }
                if id == root_id || self.overlay_inodes.contains_key(&id) {
                    self.inode_clock_hand += 1;
                    continue;
                }
                if let Some(referenced) = self.inode_refs.get_mut(&id) {
                    if *referenced {
                        *referenced = false;
                        self.inode_clock_hand += 1;
                        continue;
                    }
                }
                self.engine.inodes.remove(&id);
                self.hot_cache.remove_inode(id);
                self.inode_refs.remove(&id);
                self.inode_clock.swap_remove(self.inode_clock_hand);
                if self.inode_clock_hand >= self.inode_clock.len() {
                    self.inode_clock_hand = 0;
                }
                evicted_inodes += 1;
            }
        }
        if self.inode_clock.len() > self.engine.inodes.len() {
            self.compact_inode_clock();
        }
        let dirent_cap = cap.saturating_mul(2);
        if self.engine.dir_entries.len() > dirent_cap {
            let mut keys_to_remove = Vec::new();
            for (p, name) in self.engine.dir_entries.keys() {
                if self.engine.dir_entries.len() - keys_to_remove.len() <= dirent_cap {
                    break;
                }
                if self.overlay_dirents.contains_key(&(*p, name.clone())) {
                    continue;
                }
                keys_to_remove.push((*p, name.clone()));
            }
            for key in keys_to_remove {
                self.hot_cache.remove_dirent(key.0, &key.1);
                self.engine.dir_entries.remove(&key);
                self.evicted_cold = true;
            }
        }
        if evicted_inodes > 0 {
            self.evicted_cold = true;
        }
        evicted_inodes
    }

    #[inline]
    pub(crate) fn touch_inode_clock(&mut self, id: InodeId) {
        if self.max_cached_inodes.is_none() {
            return;
        }
        if let Some(r) = self.inode_refs.get_mut(&id) {
            *r = true;
        } else {
            self.inode_refs.insert(id, true);
            self.inode_clock.push(id);
            if self.inode_clock.len() > self.engine.inodes.len().saturating_mul(2) {
                self.compact_inode_clock();
            }
        }
    }

    pub(crate) fn compact_inode_clock(&mut self) {
        self.inode_refs
            .retain(|id, _| self.engine.inodes.contains_key(id));
        self.inode_clock
            .retain(|id| self.engine.inodes.contains_key(id));
        if self.inode_clock_hand >= self.inode_clock.len() {
            self.inode_clock_hand = 0;
        }
    }

    #[inline]
    pub(crate) fn clear_clock_state(&mut self) {
        self.inode_clock.clear();
        self.inode_clock_hand = 0;
        self.inode_refs.clear();
    }

    pub fn reclaim_replies(&mut self, mut replies: Vec<(ReplyTarget, ShardReply)>) {
        replies.clear();
        self.replies_buf = replies;
    }

    pub fn with_wal_protection(mut self, prot: ProtectionSpec) -> Self {
        self.wal_prot = prot;
        self
    }

    pub fn has_pending_work(&self) -> bool {
        self.pending_batch.is_some() || !self.next_batch.is_empty()
    }

    pub fn in_flight_op_id(&self) -> Option<AsyncSnodeOpId> {
        self.pending_batch.as_ref().map(|b| b.op_id)
    }

    pub fn pending_can_retry(&self) -> bool {
        self.pending_batch.as_ref().is_some_and(|b| !b.retried)
    }
}
