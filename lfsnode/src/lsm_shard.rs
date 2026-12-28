//! Lane-local `LsmShard` wrapper with bounded hot cache, EWMA heat tracker,
//! and double-buffered `AsyncSnodeClient` WAL group commit.

use std::cell::Cell;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use cnode::ProtectionSpec;
use morze_log::{
    encode_into, PreparedAppend, DEFAULT_MAX_RPC_BYTES, DEFAULT_MAX_SEGMENT_BYTES,
};
use morze_snode_client::{
    AsyncSnodeClient, AsyncSnodeOpId, SnodeClientError, CODE_SEALED, CODE_STALE_EPOCH,
};
use shinkansen::rpc::dispatch::Reply;

use crate::lsm_store::LsmMetadataStore;
use crate::model::{DirEntry, FsError, Inode, InodeKind, InodeMeta};
use crate::shard::ShardEngine;
use crate::shard_table::{FsShardId, InodeId};
use crate::traits::{CoordClient, ShardStore};
use crate::wal::WalOp;
use crate::wire::{FsRequest, FsResponse, CODE_FS_ERR, CODE_NOT_OWNER};

/// Default maximum number of cached inodes per shard hot cache.
pub const DEFAULT_HOT_CACHE_INODES: usize = 16_384;
/// Default maximum number of cached directory entries per shard hot cache.
pub const DEFAULT_HOT_CACHE_DIRENTS: usize = 32_768;

/// Default EWMA decay half-life in milliseconds.
pub const EWMA_HALF_LIFE_MS: f64 = 1_000.0;
/// Fraction of shard heat required to trigger an auto-split candidate.
pub const DEFAULT_HEAT_SHARE_THRESHOLD: f64 = 0.25;
/// Minimum directory ops/sec required to trigger an auto-split candidate.
pub const DEFAULT_HEAT_OPS_PER_SEC: f64 = 5_000.0;
/// Ratio between split and merge thresholds (4:1 hysteresis).
pub const MERGE_HYSTERESIS_RATIO: f64 = 4.0;
/// Cooldown between consecutive splits on the same shard.
pub const SPLIT_COOLDOWN_MS: u64 = 60_000;
/// Maximum number of tracked directories per shard heat tracker.
pub const HEAT_TRACKER_CAP: usize = 1_024;

struct InodeCacheEntry {
    inode: Inode,
    slot: usize,
    freq: Cell<u8>,
}

struct DirentCacheEntry {
    entry: DirEntry,
    slot: usize,
    freq: Cell<u8>,
}

/// Bounded, lane-local hot cache for a shard's inodes and directory entries.
/// Uses a 2-bit CLOCK slab for scan-resistant eviction with zero locks,
/// zero `unsafe`, and zero key cloning on cache hits.
/// Strictly owned by a single lane thread.
pub struct HotCache {
    inode_cap: usize,
    dirent_cap: usize,
    inodes: HashMap<InodeId, InodeCacheEntry>,
    inode_slots: Vec<Option<InodeId>>,
    inode_free: Vec<usize>,
    inode_hand: usize,
    dirents: HashMap<InodeId, HashMap<Arc<str>, DirentCacheEntry>>,
    dirent_slots: Vec<Option<(InodeId, Arc<str>)>>,
    dirent_free: Vec<usize>,
    dirent_hand: usize,
    dirent_len: usize,
}

impl Default for HotCache {
    fn default() -> Self {
        Self::new(DEFAULT_HOT_CACHE_INODES, DEFAULT_HOT_CACHE_DIRENTS)
    }
}

impl HotCache {
    pub fn new(inode_cap: usize, dirent_cap: usize) -> Self {
        Self {
            inode_cap: inode_cap.max(1),
            dirent_cap: dirent_cap.max(1),
            inodes: HashMap::new(),
            inode_slots: Vec::new(),
            inode_free: Vec::new(),
            inode_hand: 0,
            dirents: HashMap::new(),
            dirent_slots: Vec::new(),
            dirent_free: Vec::new(),
            dirent_hand: 0,
            dirent_len: 0,
        }
    }

    #[inline]
    pub fn get_inode(&self, id: InodeId) -> Option<&Inode> {
        let entry = self.inodes.get(&id)?;
        let f = entry.freq.get();
        if f < 3 {
            entry.freq.set(f + 1);
        }
        Some(&entry.inode)
    }

    pub fn put_inode(&mut self, inode: Inode) {
        let id = inode.id;
        if let Some(existing) = self.inodes.get_mut(&id) {
            existing.inode = inode;
            let f = existing.freq.get();
            if f < 3 {
                existing.freq.set(f + 1);
            }
            return;
        }
        let slot = if let Some(idx) = self.inode_free.pop() {
            self.inode_slots[idx] = Some(id);
            if self.inode_hand == idx {
                self.inode_hand = if idx + 1 >= self.inode_slots.len() {
                    0
                } else {
                    idx + 1
                };
            }
            idx
        } else if self.inode_slots.len() < self.inode_cap {
            let idx = self.inode_slots.len();
            self.inode_slots.push(Some(id));
            idx
        } else {
            let cap = self.inode_slots.len();
            loop {
                let idx = self.inode_hand;
                self.inode_hand = if idx + 1 >= cap { 0 } else { idx + 1 };
                match self.inode_slots[idx] {
                    None => {
                        self.inode_slots[idx] = Some(id);
                        break idx;
                    }
                    Some(old_id) => {
                        if let Some(old) = self.inodes.get(&old_id) {
                            let f = old.freq.get();
                            if f > 0 {
                                old.freq.set(f - 1);
                                continue;
                            }
                        }
                        self.inodes.remove(&old_id);
                        self.inode_slots[idx] = Some(id);
                        break idx;
                    }
                }
            }
        };
        self.inodes.insert(
            id,
            InodeCacheEntry {
                inode,
                slot,
                freq: Cell::new(0),
            },
        );
    }

    pub fn remove_inode(&mut self, id: InodeId) {
        if let Some(removed) = self.inodes.remove(&id) {
            if let Some(slot) = self.inode_slots.get_mut(removed.slot) {
                *slot = None;
                self.inode_free.push(removed.slot);
            }
        }
    }

    #[inline]
    pub fn get_dirent(&self, parent: InodeId, name: &str) -> Option<&DirEntry> {
        let entry = self.dirents.get(&parent)?.get(name)?;
        let f = entry.freq.get();
        if f < 3 {
            entry.freq.set(f + 1);
        }
        Some(&entry.entry)
    }

    pub fn put_dirent(&mut self, parent: InodeId, name: String, entry: DirEntry) {
        if let Some(children) = self.dirents.get_mut(&parent) {
            if let Some(existing) = children.get_mut(name.as_str()) {
                existing.entry = entry;
                let f = existing.freq.get();
                if f < 3 {
                    existing.freq.set(f + 1);
                }
                return;
            }
        }
        let name_rc: Arc<str> = Arc::from(name);
        let slot = if let Some(idx) = self.dirent_free.pop() {
            self.dirent_slots[idx] = Some((parent, Arc::clone(&name_rc)));
            if self.dirent_hand == idx {
                self.dirent_hand = if idx + 1 >= self.dirent_slots.len() {
                    0
                } else {
                    idx + 1
                };
            }
            idx
        } else if self.dirent_slots.len() < self.dirent_cap {
            let idx = self.dirent_slots.len();
            self.dirent_slots.push(Some((parent, Arc::clone(&name_rc))));
            idx
        } else {
            let cap = self.dirent_slots.len();
            loop {
                let idx = self.dirent_hand;
                self.dirent_hand = if idx + 1 >= cap { 0 } else { idx + 1 };
                let Some((old_parent, old_name)) = self.dirent_slots[idx].clone() else {
                    self.dirent_slots[idx] = Some((parent, Arc::clone(&name_rc)));
                    break idx;
                };
                let mut skip = false;
                let mut remove_parent = false;
                if let Some(children) = self.dirents.get_mut(&old_parent) {
                    if let Some(old) = children.get(old_name.as_ref()) {
                        let f = old.freq.get();
                        if f > 0 {
                            old.freq.set(f - 1);
                            skip = true;
                        }
                    }
                    if !skip && children.remove(old_name.as_ref()).is_some() {
                        self.dirent_len -= 1;
                        remove_parent = children.is_empty();
                    }
                }
                if skip {
                    continue;
                }
                if remove_parent {
                    self.dirents.remove(&old_parent);
                }
                self.dirent_slots[idx] = Some((parent, Arc::clone(&name_rc)));
                break idx;
            }
        };
        self.dirents.entry(parent).or_default().insert(
            name_rc,
            DirentCacheEntry {
                entry,
                slot,
                freq: Cell::new(0),
            },
        );
        self.dirent_len += 1;
    }

    pub fn remove_dirent(&mut self, parent: InodeId, name: &str) {
        let mut remove_parent = false;
        if let Some(children) = self.dirents.get_mut(&parent) {
            if let Some(removed) = children.remove(name) {
                if let Some(slot) = self.dirent_slots.get_mut(removed.slot) {
                    *slot = None;
                    self.dirent_free.push(removed.slot);
                }
                self.dirent_len -= 1;
                remove_parent = children.is_empty();
            }
        }
        if remove_parent {
            self.dirents.remove(&parent);
        }
    }

    pub fn remove_dir_children(&mut self, parent: InodeId) {
        if let Some(removed) = self.dirents.remove(&parent) {
            for (_, entry) in removed {
                if let Some(slot) = self.dirent_slots.get_mut(entry.slot) {
                    *slot = None;
                    self.dirent_free.push(entry.slot);
                }
                self.dirent_len = self.dirent_len.saturating_sub(1);
            }
        }
    }

    pub fn inode_len(&self) -> usize {
        self.inodes.len()
    }

    pub fn dirent_len(&self) -> usize {
        self.dirent_len
    }

    pub fn clear(&mut self) {
        self.inodes.clear();
        self.inode_slots.clear();
        self.inode_free.clear();
        self.inode_hand = 0;
        self.dirents.clear();
        self.dirent_slots.clear();
        self.dirent_free.clear();
        self.dirent_hand = 0;
        self.dirent_len = 0;
    }
}

/// Split recommendation emitted by [`HeatTracker`].
#[derive(Clone, Debug, PartialEq)]
pub struct SplitCandidate {
    pub shard_id: FsShardId,
    pub dir_inode: InodeId,
    pub target_child_shard: FsShardId,
    pub target_lane: usize,
    pub ops_per_sec: f64,
}

/// Per-directory decaying EWMA op counter with bounded capacity.
/// Detects hot subdirectories for automatic shard splitting and cool shards
/// for merge hysteresis without per-op heap allocations in steady state.
pub struct HeatTracker {
    cap: usize,
    dirs: BTreeMap<InodeId, (f64, u64)>,
    shard_heat: f64,
    shard_last_ms: u64,
    last_split_ms: Option<u64>,
    split_in_flight: bool,
    half_life_ms: f64,
    heat_share_threshold: f64,
    heat_ops_per_sec: f64,
    cooldown_ms: u64,
}

impl Default for HeatTracker {
    fn default() -> Self {
        Self::new(HEAT_TRACKER_CAP)
    }
}

impl HeatTracker {
    pub fn new(cap: usize) -> Self {
        Self {
            cap: cap.max(1),
            dirs: BTreeMap::new(),
            shard_heat: 0.0,
            shard_last_ms: 0,
            last_split_ms: None,
            split_in_flight: false,
            half_life_ms: EWMA_HALF_LIFE_MS,
            heat_share_threshold: DEFAULT_HEAT_SHARE_THRESHOLD,
            heat_ops_per_sec: DEFAULT_HEAT_OPS_PER_SEC,
            cooldown_ms: SPLIT_COOLDOWN_MS,
        }
    }

    #[inline]
    fn decay(&self, value: f64, last_ms: u64, now_ms: u64) -> f64 {
        if now_ms <= last_ms {
            return value;
        }
        let dt = (now_ms - last_ms) as f64;
        value * 0.5_f64.powf(dt / self.half_life_ms)
    }

    #[inline]
    fn heat_to_ops_per_sec(&self, heat: f64) -> f64 {
        // Steady-state EWMA sum for Poisson rate r and half-life H is r * H / ln(2).
        heat * std::f64::consts::LN_2 / (self.half_life_ms / 1000.0)
    }

    /// Record one metadata operation targeting directory `dir` at `now_ms`.
    pub fn record_op(&mut self, dir: InodeId, now_ms: u64) {
        self.shard_heat = self.decay(self.shard_heat, self.shard_last_ms, now_ms) + 1.0;
        self.shard_last_ms = self.shard_last_ms.max(now_ms);

        if let Some((h, last)) = self.dirs.get_mut(&dir) {
            let dt = now_ms.saturating_sub(*last) as f64;
            if dt > 0.0 {
                *h *= 0.5_f64.powf(dt / self.half_life_ms);
                *last = now_ms;
            }
            *h += 1.0;
            return;
        }

        if self.dirs.len() >= self.cap {
            if let Some((cool_id, _)) = self
                .dirs
                .iter()
                .map(|(&id, &(h, last))| (id, self.decay(h, last, now_ms)))
                .min_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal))
            {
                self.dirs.remove(&cool_id);
            }
        }
        self.dirs.insert(dir, (1.0, now_ms));
    }

    /// Return current estimated ops/sec for `dir` after decaying to `now_ms`.
    pub fn dir_ops_per_sec(&mut self, dir: InodeId, now_ms: u64) -> f64 {
        let Some(&(h, last)) = self.dirs.get(&dir) else {
            return 0.0;
        };
        let decayed = self.decay(h, last, now_ms);
        if let Some(entry) = self.dirs.get_mut(&dir) {
            *entry = (decayed, last.max(now_ms));
        }
        self.heat_to_ops_per_sec(decayed)
    }

    /// Return current estimated ops/sec for the whole shard after decaying to `now_ms`.
    pub fn shard_ops_per_sec(&mut self, now_ms: u64) -> f64 {
        self.shard_heat = self.decay(self.shard_heat, self.shard_last_ms, now_ms);
        self.shard_last_ms = self.shard_last_ms.max(now_ms);
        self.heat_to_ops_per_sec(self.shard_heat)
    }

    pub fn split_in_flight(&self) -> bool {
        self.split_in_flight
    }

    pub fn mark_split_started(&mut self, now_ms: u64) {
        self.split_in_flight = true;
        self.last_split_ms = Some(now_ms);
    }

    pub fn mark_split_finished(&mut self) {
        self.split_in_flight = false;
    }

    pub fn cooldown_elapsed(&self, now_ms: u64) -> bool {
        match self.last_split_ms {
            None => true,
            Some(last) => now_ms.saturating_sub(last) >= self.cooldown_ms,
        }
    }

    /// Check whether `dir` should be split at `now_ms`.
    ///
    /// Triggers when:
    /// - No split is already in flight and cooldown has elapsed, AND
    /// - Either `dir_split_threshold` is set and `dir` ops/s >= threshold, OR
    ///   `dir` exceeds 25% of shard heat AND 5,000 ops/s.
    pub fn should_split(
        &mut self,
        dir: InodeId,
        dir_split_threshold: Option<u64>,
        now_ms: u64,
    ) -> Option<f64> {
        if self.split_in_flight || !self.cooldown_elapsed(now_ms) {
            return None;
        }
        self.shard_heat = self.decay(self.shard_heat, self.shard_last_ms, now_ms);
        self.shard_last_ms = self.shard_last_ms.max(now_ms);

        let &(raw_h, last) = self.dirs.get(&dir)?;
        let dir_heat = self.decay(raw_h, last, now_ms);
        if let Some(entry) = self.dirs.get_mut(&dir) {
            *entry = (dir_heat, last.max(now_ms));
        }
        let dir_ops = self.heat_to_ops_per_sec(dir_heat);

        if let Some(explicit) = dir_split_threshold {
            if dir_ops >= explicit as f64 {
                return Some(dir_ops);
            }
        }
        let share = if self.shard_heat > 0.0 {
            dir_heat / self.shard_heat
        } else {
            0.0
        };
        if share > self.heat_share_threshold && dir_ops > self.heat_ops_per_sec {
            Some(dir_ops)
        } else {
            None
        }
    }

    /// Check whether this shard is cool enough to merge back into its parent
    /// using 4:1 hysteresis relative to the split threshold.
    pub fn should_merge(&mut self, dir_merge_threshold: Option<u64>, now_ms: u64) -> bool {
        if self.split_in_flight || !self.cooldown_elapsed(now_ms) {
            return false;
        }
        let ops = self.shard_ops_per_sec(now_ms);
        let threshold = dir_merge_threshold
            .map(|t| t as f64)
            .unwrap_or(self.heat_ops_per_sec / MERGE_HYSTERESIS_RATIO);
        ops < threshold
    }

    /// Evaluate `dir` and, if hot, emit a [`SplitCandidate`] targeting the
    /// least-loaded lane in `lane_loads`.
    pub fn maybe_emit_split(
        &mut self,
        shard_id: FsShardId,
        dir: InodeId,
        dir_split_threshold: Option<u64>,
        min_child_shard_id: FsShardId,
        num_lanes: usize,
        lane_loads: &[u64],
        now_ms: u64,
    ) -> Option<SplitCandidate> {
        let ops_per_sec = self.should_split(dir, dir_split_threshold, now_ms)?;
        let lanes = num_lanes.max(1);
        let (target_lane, target_child_shard) =
            select_child_shard_for_least_loaded_lane(min_child_shard_id, lanes, lane_loads);
        Some(SplitCandidate {
            shard_id,
            dir_inode: dir,
            target_child_shard,
            target_lane,
            ops_per_sec,
        })
    }
}

/// Select the least-loaded lane and return `(target_lane, child_shard_id)`
/// where `child_shard_id >= min_shard_id` and `child_shard_id % num_lanes == target_lane`.
pub fn select_child_shard_for_least_loaded_lane(
    min_shard_id: FsShardId,
    num_lanes: usize,
    lane_loads: &[u64],
) -> (usize, FsShardId) {
    let lanes = num_lanes.max(1);
    let mut best_lane = 0usize;
    let mut best_load = u64::MAX;
    for lane in 0..lanes {
        let load = lane_loads.get(lane).copied().unwrap_or(0);
        if load < best_load {
            best_load = load;
            best_lane = lane;
        }
    }
    let cur_mod = (min_shard_id as usize) % lanes;
    let delta = (best_lane + lanes - cur_mod) % lanes;
    (best_lane, min_shard_id.saturating_add(delta as FsShardId))
}

/// Origin of a pending RPC reply so completions route back either locally
/// or across the `rtrb` forwarding mesh.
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
    pub replies: Vec<(ReplyTarget, Reply)>,
    pub evict_shard: bool,
    pub lsm_mirror_errors: u64,
}

/// Apply a committed [`WalOp`] to both `ShardEngine` memory and `HotCache`.
pub fn apply_wal_op(engine: &mut ShardEngine, cache: &mut HotCache, op: &WalOp) {
    let mut target = EngineCacheTarget {
        engine,
        cache,
        lsm: None,
        lsn: 0,
        lsm_err: None,
    };
    dispatch_wal_op(&mut target, op);
}

fn apply_and_mirror_wal_op(
    engine: &mut ShardEngine,
    cache: &mut HotCache,
    lsm: Option<&mut LsmMetadataStore>,
    lsn: u64,
    op: &WalOp,
) -> Result<(), FsError> {
    let mut target = EngineCacheTarget {
        engine,
        cache,
        lsm,
        lsn,
        lsm_err: None,
    };
    dispatch_wal_op(&mut target, op);
    match target.lsm_err {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

trait WalTarget {
    fn get_inode(&self, id: InodeId) -> Option<Inode>;
    fn put_inode(&mut self, node: Inode);
    fn remove_inode(&mut self, id: InodeId);
    fn put_dirent(&mut self, parent: InodeId, name: String, entry: DirEntry);
    fn remove_dirent(&mut self, parent: InodeId, name: &str);
    fn remove_dir_children(&mut self, parent: InodeId);
    fn advance_next_inode(&mut self, _inode: InodeId) {}
}

struct EngineCacheTarget<'a> {
    engine: &'a mut ShardEngine,
    cache: &'a mut HotCache,
    lsm: Option<&'a mut LsmMetadataStore>,
    lsn: u64,
    lsm_err: Option<FsError>,
}

impl EngineCacheTarget<'_> {
    fn record_lsm_err(&mut self, err: FsError) {
        if self.lsm_err.is_none() {
            self.lsm_err = Some(err);
        }
    }
}

impl WalTarget for EngineCacheTarget<'_> {
    fn get_inode(&self, id: InodeId) -> Option<Inode> {
        self.engine.inodes.get(&id).cloned()
    }

    fn put_inode(&mut self, node: Inode) {
        if let Some(ref mut lsm) = self.lsm {
            if let Err(err) = lsm.put_inode(&node, self.lsn) {
                self.record_lsm_err(err);
            }
        }
        self.engine.inodes.insert(node.id, node.clone());
        self.cache.put_inode(node);
    }

    fn remove_inode(&mut self, id: InodeId) {
        if let Some(ref mut lsm) = self.lsm {
            lsm.delete_inode(id, self.lsn);
        }
        self.engine.inodes.remove(&id);
        self.cache.remove_inode(id);
    }

    fn put_dirent(&mut self, parent: InodeId, name: String, entry: DirEntry) {
        if let Some(ref mut lsm) = self.lsm {
            if let Err(err) = lsm.put_dirent(parent, &name, &entry, self.lsn) {
                self.record_lsm_err(err);
            }
        }
        self.engine
            .dir_entries
            .insert((parent, name.clone()), entry.clone());
        self.cache.put_dirent(parent, name, entry);
    }

    fn remove_dirent(&mut self, parent: InodeId, name: &str) {
        if let Some(ref mut lsm) = self.lsm {
            lsm.delete_dirent(parent, name, self.lsn);
        }
        self.engine.dir_entries.remove(&(parent, name.to_string()));
        self.cache.remove_dirent(parent, name);
    }

    fn remove_dir_children(&mut self, parent: InodeId) {
        if let Some(ref mut lsm) = self.lsm {
            for (_, name) in self
                .engine
                .dir_entries
                .keys()
                .filter(|(p, _)| *p == parent)
            {
                lsm.delete_dirent(parent, name, self.lsn);
            }
        }
        self.engine.dir_entries.retain(|(p, _), _| *p != parent);
        self.cache.remove_dir_children(parent);
    }

    fn advance_next_inode(&mut self, inode: InodeId) {
        if inode >= self.engine.next_inode {
            self.engine.next_inode = inode + 1;
        }
    }
}

struct OverlayTarget<'a> {
    engine: &'a ShardEngine,
    overlay_inodes: &'a mut HashMap<InodeId, Option<Inode>>,
    overlay_dirents: &'a mut HashMap<(InodeId, String), Option<DirEntry>>,
}

impl WalTarget for OverlayTarget<'_> {
    fn get_inode(&self, id: InodeId) -> Option<Inode> {
        if let Some(entry) = self.overlay_inodes.get(&id) {
            return entry.clone();
        }
        self.engine.inodes.get(&id).cloned()
    }

    fn put_inode(&mut self, node: Inode) {
        self.overlay_inodes.insert(node.id, Some(node));
    }

    fn remove_inode(&mut self, id: InodeId) {
        self.overlay_inodes.insert(id, None);
    }

    fn put_dirent(&mut self, parent: InodeId, name: String, entry: DirEntry) {
        self.overlay_dirents.insert((parent, name), Some(entry));
    }

    fn remove_dirent(&mut self, parent: InodeId, name: &str) {
        self.overlay_dirents.insert((parent, name.to_string()), None);
    }

    fn remove_dir_children(&mut self, parent: InodeId) {
        for (p, name) in self.engine.dir_entries.keys() {
            if *p == parent {
                self.overlay_dirents.insert((*p, name.clone()), None);
            }
        }
        let overlay_keys: Vec<(InodeId, String)> = self
            .overlay_dirents
            .keys()
            .filter(|(p, _)| *p == parent)
            .cloned()
            .collect();
        for k in overlay_keys {
            self.overlay_dirents.insert(k, None);
        }
    }
}

fn dispatch_wal_op<T: WalTarget>(target: &mut T, op: &WalOp) {
    match op {
        WalOp::Mkdir {
            parent,
            name,
            inode,
            meta,
            settings,
        } => {
            target.put_inode(Inode::new_dir(
                *inode,
                Some(*parent),
                meta.clone(),
                settings.clone(),
            ));
            target.put_dirent(*parent, name.clone(), DirEntry::Inode(*inode));
            target.advance_next_inode(*inode);
        }
        WalOp::Create {
            parent,
            name,
            inode,
            meta,
            settings,
        } => {
            target.put_inode(Inode::new_file(
                *inode,
                *parent,
                meta.clone(),
                settings.clone(),
            ));
            target.put_dirent(*parent, name.clone(), DirEntry::Inode(*inode));
            target.advance_next_inode(*inode);
        }
        WalOp::Unlink {
            parent,
            name,
            inode,
        }
        | WalOp::Rmdir {
            parent,
            name,
            inode,
        } => {
            target.remove_dirent(*parent, name);
            target.remove_inode(*inode);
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
                target.remove_inode(*old);
            }
            target.remove_dirent(*src_parent, src_name);
            target.put_dirent(*dst_parent, dst_name.clone(), DirEntry::Inode(*inode));
            if let Some(mut node) = target.get_inode(*inode) {
                node.parent = Some(*dst_parent);
                node.meta.ctime_ms = *now_ms;
                target.put_inode(node);
            }
        }
        WalOp::SetPerms {
            inode,
            uid,
            gid,
            mode,
            now_ms,
        } => {
            if let Some(mut node) = target.get_inode(*inode) {
                node.meta.uid = *uid;
                node.meta.gid = *gid;
                node.meta.mode = *mode;
                node.meta.ctime_ms = *now_ms;
                target.put_inode(node);
            }
        }
        WalOp::SetDirSettings {
            inode,
            settings,
            now_ms,
        } => {
            if let Some(mut node) = target.get_inode(*inode) {
                node.settings = Some(settings.clone());
                node.meta.ctime_ms = *now_ms;
                target.put_inode(node);
            }
        }
        WalOp::CommitRollingAppend {
            inode,
            extent,
            new_size,
            now_ms,
        } => {
            if let Some(mut node) = target.get_inode(*inode) {
                if let Some(prev) = node.extents.last_mut() {
                    prev.sealed = true;
                }
                node.extents.push(extent.clone());
                node.meta.size = *new_size;
                node.meta.mtime_ms = *now_ms;
                target.put_inode(node);
            }
        }
        WalOp::CommitTailAppend {
            inode,
            new_tail_len,
            new_size,
            now_ms,
        } => {
            if let Some(mut node) = target.get_inode(*inode) {
                if let Some(tail) = node.extents.last_mut() {
                    tail.len = *new_tail_len;
                }
                node.meta.size = *new_size;
                node.meta.mtime_ms = *now_ms;
                target.put_inode(node);
            }
        }
        WalOp::SealFile { inode, now_ms } => {
            if let Some(mut node) = target.get_inode(*inode) {
                if let Some(tail) = node.extents.last_mut() {
                    tail.sealed = true;
                }
                node.meta.ctime_ms = *now_ms;
                target.put_inode(node);
            }
        }
        WalOp::ReplaceExtents {
            inode,
            expected_extents_len: _,
            new_extents,
            now_ms,
        } => {
            if let Some(mut node) = target.get_inode(*inode) {
                node.extents = new_extents.clone();
                node.meta.ctime_ms = *now_ms;
                target.put_inode(node);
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
                target.remove_inode(*id);
                target.remove_dir_children(*id);
            }
            target.put_dirent(
                *parent,
                name.clone(),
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
                target.put_inode(node.clone());
            }
            for ((p, child_name), v) in dir_entries {
                target.put_dirent(*p, child_name.clone(), v.clone());
            }
            if let Some(root) = inodes.iter().find(|n| n.parent.is_none()) {
                target.put_dirent(*parent, name.clone(), DirEntry::Inode(root.id));
                if let Some(mut r) = target.get_inode(root.id) {
                    r.parent = Some(*parent);
                    target.put_inode(r);
                }
            } else {
                target.remove_dirent(*parent, name);
            }
        }
    }
}

/// Extract the target `FsShardId` from any [`FsRequest`].
pub fn request_shard_id(req: &FsRequest) -> FsShardId {
    match *req {
        FsRequest::Lookup { shard_id, .. }
        | FsRequest::Stat { shard_id, .. }
        | FsRequest::Readdir { shard_id, .. }
        | FsRequest::Mkdir { shard_id, .. }
        | FsRequest::Create { shard_id, .. }
        | FsRequest::Unlink { shard_id, .. }
        | FsRequest::Rmdir { shard_id, .. }
        | FsRequest::Rename { shard_id, .. }
        | FsRequest::SetPerms { shard_id, .. }
        | FsRequest::SetDirSettings { shard_id, .. }
        | FsRequest::GetDirSettings { shard_id, .. }
        | FsRequest::CommitRollingAppend { shard_id, .. }
        | FsRequest::CommitTailAppend { shard_id, .. }
        | FsRequest::SealFile { shard_id, .. }
        | FsRequest::ReplaceExtents { shard_id, .. }
        | FsRequest::Checkpoint { shard_id }
        | FsRequest::SplitSubtree { shard_id, .. }
        | FsRequest::PrepareMerge { shard_id, .. }
        | FsRequest::CompleteMerge { shard_id, .. } => shard_id,
    }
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
    lsm: Option<LsmMetadataStore>,
    max_cached_inodes: Option<usize>,
    overlay_inodes: HashMap<InodeId, Option<Inode>>,
    overlay_dirents: HashMap<(InodeId, String), Option<DirEntry>>,
    virtual_next_inode: Option<InodeId>,
    wal_prot: ProtectionSpec,
    frame_buf: Vec<u8>,
    replies_buf: Vec<(ReplyTarget, Reply)>,
    inode_clock: Vec<InodeId>,
    inode_clock_hand: usize,
    inode_refs: HashMap<InodeId, bool>,
    dirent_clock: Vec<(InodeId, String)>,
    dirent_clock_hand: usize,
    dirent_refs: HashMap<InodeId, HashMap<String, bool>>,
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
            dirent_clock: Vec::new(),
            dirent_clock_hand: 0,
            dirent_refs: HashMap::new(),
        }
    }

    #[inline]
    fn touch_inode_clock(&mut self, id: InodeId) {
        if self.max_cached_inodes.is_none() {
            return;
        }
        if let Some(r) = self.inode_refs.get_mut(&id) {
            *r = true;
        } else {
            self.inode_refs.insert(id, true);
            self.inode_clock.push(id);
        }
    }

    #[inline]
    fn touch_dirent_clock_ref(&mut self, parent: InodeId, name: &str) {
        if self.max_cached_inodes.is_none() {
            return;
        }
        if let Some(r) = self
            .dirent_refs
            .get_mut(&parent)
            .and_then(|m| m.get_mut(name))
        {
            *r = true;
            return;
        }
        let owned = name.to_string();
        self.dirent_refs
            .entry(parent)
            .or_default()
            .insert(owned.clone(), true);
        self.dirent_clock.push((parent, owned));
    }

    #[inline]
    fn touch_dirent_clock(&mut self, key: (InodeId, String)) {
        if self.max_cached_inodes.is_none() {
            return;
        }
        if let Some(r) = self
            .dirent_refs
            .get_mut(&key.0)
            .and_then(|m| m.get_mut(key.1.as_str()))
        {
            *r = true;
            return;
        }
        self.dirent_refs
            .entry(key.0)
            .or_default()
            .insert(key.1.clone(), true);
        self.dirent_clock.push(key);
    }

    #[inline]
    fn clear_clock_state(&mut self) {
        self.inode_clock.clear();
        self.inode_clock_hand = 0;
        self.inode_refs.clear();
        self.dirent_clock.clear();
        self.dirent_clock_hand = 0;
        self.dirent_refs.clear();
    }

    pub fn with_lsm(mut self, lsm: LsmMetadataStore) -> Self {
        self.lsm = Some(lsm);
        self
    }

    /// Invalidate the LSM view and hot cache after an out-of-band `engine`
    /// mutation (such as `split_subtree` or `complete_merge`) so subsequent
    /// reads never serve stale split-off or missing merged-in entries.
    pub fn invalidate_lsm(&mut self) {
        self.hot_cache.clear();
        self.lsm = None;
        self.lsm_degraded = true;
        self.clear_clock_state();
        self.overlay_inodes.clear();
        self.overlay_dirents.clear();
        self.virtual_next_inode = None;
    }

    /// Configure an upper bound on clean inodes retained in `engine.inodes`
    /// after LSM flushes. `None` (default) preserves full in-RAM residency.
    pub fn with_max_cached_inodes(mut self, cap: Option<usize>) -> Self {
        self.max_cached_inodes = cap;
        self
    }

    /// Update the clean inode cache cap for cold eviction after LSM flushes.
    pub fn set_max_cached_inodes(&mut self, cap: Option<usize>) {
        self.max_cached_inodes = cap;
    }

    pub fn max_cached_inodes(&self) -> Option<usize> {
        self.max_cached_inodes
    }

    /// Reopen a shard backed by `LsmMetadataStore` without loading a monolithic
    /// `ShardCheckpoint`. Only the root inode is eagerly seeded in RAM; all
    /// other metadata is faulted on demand from `lsm` via `*_with_store`.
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
        let root = match lsm.get_inode(store, root_inode)? {
            Some(node) => node,
            None => Inode::new_dir(root_inode, None, InodeMeta::new(0, 0, 0o755, 0), None),
        };
        inodes.insert(root_inode, root);
        let applied_lsn = lsm.manifest().wal_checkpoint_lsn;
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

    /// Flush the LSM memtable to L0 without running compaction on the lane thread,
    /// and evict cold entries if the flush succeeded.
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

    /// Evict clean (non-overlay, non-root) inodes and clean directory entries
    /// from `engine` down to `max_cached_inodes` once flushed to `LsmMetadataStore`
    /// using CLOCK second-chance eviction with zero per-call `Vec` allocation.
    /// Returns the number of evicted inodes.
    pub fn evict_cold_entries(&mut self) -> usize {
        if self.lsm_degraded || self.lsm.as_ref().is_none_or(|l| l.memtable_len() > 0) {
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
                    if !self.inode_refs.contains_key(&id) {
                        self.inode_refs.insert(id, false);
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
        // Trim clean directory entries using CLOCK eviction, keeping RAM bounded.
        let dirent_cap = cap.saturating_mul(2).max(1);
        if self.engine.dir_entries.len() > dirent_cap {
            let dirent_ref_count: usize = self.dirent_refs.values().map(|m| m.len()).sum();
            if self.dirent_clock.len() != self.engine.dir_entries.len()
                || dirent_ref_count != self.engine.dir_entries.len()
            {
                for key in self.engine.dir_entries.keys() {
                    if !self
                        .dirent_refs
                        .get(&key.0)
                        .is_some_and(|m| m.contains_key(key.1.as_str()))
                    {
                        self.dirent_refs
                            .entry(key.0)
                            .or_default()
                            .insert(key.1.clone(), false);
                        self.dirent_clock.push(key.clone());
                    }
                }
            }
            let mut budget = self.dirent_clock.len().saturating_mul(2).saturating_add(1);
            while self.engine.dir_entries.len() > dirent_cap
                && !self.dirent_clock.is_empty()
                && budget > 0
            {
                budget -= 1;
                if self.dirent_clock_hand >= self.dirent_clock.len() {
                    self.dirent_clock_hand = 0;
                }
                let remove_entry = {
                    let key = &self.dirent_clock[self.dirent_clock_hand];
                    if !self.engine.dir_entries.contains_key(key) {
                        true
                    } else if self.overlay_dirents.contains_key(key) {
                        false
                    } else if let Some(referenced) = self
                        .dirent_refs
                        .get_mut(&key.0)
                        .and_then(|m| m.get_mut(key.1.as_str()))
                    {
                        if *referenced {
                            *referenced = false;
                            false
                        } else {
                            true
                        }
                    } else {
                        true
                    }
                };
                if !remove_entry {
                    self.dirent_clock_hand += 1;
                    continue;
                }
                let key = self.dirent_clock.swap_remove(self.dirent_clock_hand);
                if self.dirent_clock_hand >= self.dirent_clock.len() {
                    self.dirent_clock_hand = 0;
                }
                if let Some(children) = self.dirent_refs.get_mut(&key.0) {
                    children.remove(key.1.as_str());
                    if children.is_empty() {
                        self.dirent_refs.remove(&key.0);
                    }
                }
                if self.engine.dir_entries.remove(&key).is_some() {
                    self.hot_cache.remove_dirent(key.0, &key.1);
                }
            }
        }
        evicted_inodes
    }

    /// Return a drained replies buffer for reuse across WAL batch completions.
    pub fn reclaim_replies(&mut self, mut replies: Vec<(ReplyTarget, Reply)>) {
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

    /// Hot-cache-backed lookup (zero I/O, zero locks).
    pub fn lookup_cached(&mut self, parent: InodeId, name: &str, now_ms: u64) -> Option<DirEntry> {
        self.lookup_cached_hit(parent, name, now_ms).0
    }

    /// Hot-cache-backed lookup returning `(entry, cache_hit)`.
    pub fn lookup_cached_hit(
        &mut self,
        parent: InodeId,
        name: &str,
        now_ms: u64,
    ) -> (Option<DirEntry>, bool) {
        self.heat.record_op(parent, now_ms);
        if let Some(entry) = self.hot_cache.get_dirent(parent, name).cloned() {
            self.touch_dirent_clock_ref(parent, name);
            return (Some(entry), true);
        }
        let key = (parent, name.to_string());
        let Some(entry) = self.engine.dir_entries.get(&key).cloned() else {
            return (None, false);
        };
        self.touch_dirent_clock(key);
        self.hot_cache
            .put_dirent(parent, name.to_string(), entry.clone());
        (Some(entry), false)
    }

    /// Hot-cache-backed stat (zero I/O, zero locks).
    pub fn stat_cached(&mut self, inode: InodeId, now_ms: u64) -> Result<Inode, FsError> {
        self.stat_cached_hit(inode, now_ms).0
    }

    /// Hot-cache-backed stat returning `(inode, cache_hit)`.
    pub fn stat_cached_hit(
        &mut self,
        inode: InodeId,
        now_ms: u64,
    ) -> (Result<Inode, FsError>, bool) {
        self.heat.record_op(inode, now_ms);
        if let Some(node) = self.hot_cache.get_inode(inode).cloned() {
            self.touch_inode_clock(inode);
            return (Ok(node), true);
        }
        match self.engine.stat(inode) {
            Ok(node) => {
                let cloned = node.clone();
                self.touch_inode_clock(inode);
                self.hot_cache.put_inode(cloned.clone());
                (Ok(cloned), false)
            }
            Err(e) => (Err(e), false),
        }
    }

    /// Readdir with heat tracking.
    pub fn readdir_cached(
        &mut self,
        dir: InodeId,
        now_ms: u64,
    ) -> Result<Vec<(String, DirEntry)>, FsError> {
        self.heat.record_op(dir, now_ms);
        self.touch_inode_clock(dir);
        self.engine.readdir(dir)
    }

    /// Lookup checking `overlay`, `hot_cache`, `engine.dir_entries`, and
    /// falling back to `LsmMetadataStore` on cache miss.
    /// Returns `(entry, cache_hit)`.
    pub fn lookup_with_store(
        &mut self,
        parent: InodeId,
        name: &str,
        store: &dyn ShardStore,
        now_ms: u64,
    ) -> Result<(Option<DirEntry>, bool), FsError> {
        self.heat.record_op(parent, now_ms);
        let key = (parent, name.to_string());
        if let Some(ov) = self.overlay_dirents.get(&key) {
            return Ok((ov.clone(), true));
        }
        if let Some(entry) = self.hot_cache.get_dirent(parent, name).cloned() {
            self.touch_dirent_clock(key);
            return Ok((Some(entry), true));
        }
        if let Some(entry) = self.engine.dir_entries.get(&key).cloned() {
            self.touch_dirent_clock(key);
            self.hot_cache
                .put_dirent(parent, name.to_string(), entry.clone());
            return Ok((Some(entry), false));
        }
        if !self.lsm_degraded {
            if let Some(ref mut lsm) = self.lsm {
                if let Some(entry) = lsm.get_dirent(store, parent, name)? {
                    self.touch_dirent_clock(key);
                    self.hot_cache
                        .put_dirent(parent, name.to_string(), entry.clone());
                    return Ok((Some(entry), false));
                }
            }
        }
        Ok((None, false))
    }

    /// Stat checking `overlay`, `hot_cache`, `engine.inodes`, and falling back
    /// to `LsmMetadataStore` on cache miss. Returns `(inode, cache_hit)`.
    pub fn stat_with_store(
        &mut self,
        inode: InodeId,
        store: &dyn ShardStore,
        now_ms: u64,
    ) -> Result<(Inode, bool), FsError> {
        self.heat.record_op(inode, now_ms);
        if let Some(ov) = self.overlay_inodes.get(&inode) {
            return ov
                .clone()
                .map(|n| (n, true))
                .ok_or(FsError::InodeNotFound(inode));
        }
        if let Some(node) = self.hot_cache.get_inode(inode).cloned() {
            self.touch_inode_clock(inode);
            return Ok((node, true));
        }
        if let Ok(node) = self.engine.stat(inode) {
            let cloned = node.clone();
            self.touch_inode_clock(inode);
            self.hot_cache.put_inode(cloned.clone());
            return Ok((cloned, false));
        }
        if !self.lsm_degraded {
            if let Some(ref mut lsm) = self.lsm {
                if let Some(node) = lsm.get_inode(store, inode)? {
                    self.touch_inode_clock(inode);
                    self.hot_cache.put_inode(node.clone());
                    return Ok((node, false));
                }
            }
        }
        Err(FsError::InodeNotFound(inode))
    }

    /// Paginated readdir merging `LsmMetadataStore` (when attached), in-RAM
    /// `engine.dir_entries`, and uncommitted `overlay_dirents` (honoring tombstones).
    pub fn readdir_page_with_store(
        &mut self,
        dir: InodeId,
        cursor: &str,
        limit: u32,
        store: &dyn ShardStore,
        now_ms: u64,
    ) -> Result<(Vec<(String, DirEntry)>, bool, String), FsError> {
        let (node, _) = self.stat_with_store(dir, store, now_ms)?;
        if node.kind != InodeKind::Dir {
            return Err(FsError::NotADir(dir));
        }
        let page_cap = if limit == 0 {
            crate::wire::READDIR_DEFAULT_LIMIT
        } else {
            limit.clamp(1, crate::wire::READDIR_MAX_LIMIT)
        } as usize;

        if self.lsm.is_none() {
            return self.engine.readdir_page(dir, cursor, limit);
        }

        // Fast path: if no overlay deletions affect this dir and we want a single
        // page from LSM, over-fetch slightly to tolerate tombstones overlaid in RAM.
        let overlay_tombstones = self
            .overlay_dirents
            .iter()
            .filter(|((p, _), v)| *p == dir && v.is_none())
            .count();
        let fetch_limit = page_cap.saturating_add(overlay_tombstones).saturating_add(1);

        let mut merged: BTreeMap<String, DirEntry> = BTreeMap::new();
        if let Some(ref mut lsm) = self.lsm {
            let lsm_entries = lsm.readdir(
                store,
                dir,
                if cursor.is_empty() { None } else { Some(cursor) },
                fetch_limit,
            )?;
            for (name, entry) in lsm_entries {
                merged.insert(name, entry);
            }
        }
        let start = if cursor.is_empty() {
            std::ops::Bound::Included((dir, String::new()))
        } else {
            std::ops::Bound::Excluded((dir, cursor.to_string()))
        };
        for ((_, name), entry) in self
            .engine
            .dir_entries
            .range((start, std::ops::Bound::Unbounded))
            .take_while(|((p, _), _)| *p == dir)
            .take(fetch_limit)
        {
            merged.insert(name.clone(), entry.clone());
        }
        for ((p, name), ov) in &self.overlay_dirents {
            if *p != dir {
                continue;
            }
            if !cursor.is_empty() && name.as_str() <= cursor {
                continue;
            }
            match ov {
                Some(entry) => {
                    merged.insert(name.clone(), entry.clone());
                }
                None => {
                    merged.remove(name.as_str());
                }
            }
        }

        let mut entries: Vec<(String, DirEntry)> = merged.into_iter().take(page_cap + 1).collect();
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

    /// Paginated readdir with heat tracking.
    pub fn readdir_page_cached(
        &mut self,
        dir: InodeId,
        cursor: &str,
        limit: u32,
        now_ms: u64,
    ) -> Result<(Vec<(String, DirEntry)>, bool, String), FsError> {
        self.heat.record_op(dir, now_ms);
        self.engine.readdir_page(dir, cursor, limit)
    }

    /// GetDirSettings with heat tracking.
    pub fn get_dir_settings_cached(
        &mut self,
        dir: InodeId,
        now_ms: u64,
    ) -> Result<crate::model::ResolvedDirSettings, FsError> {
        self.heat.record_op(dir, now_ms);
        self.engine.get_dir_settings(dir)
    }

    fn effective_next_inode(&self) -> InodeId {
        self.virtual_next_inode.unwrap_or(self.engine.next_inode)
    }

    fn alloc_virtual_inode(&mut self) -> Result<InodeId, FsError> {
        let next = self.effective_next_inode();
        if next >= self.engine.inode_hi {
            return Err(FsError::InodeRangeExhausted(self.engine.shard_id));
        }
        self.virtual_next_inode = Some(next + 1);
        Ok(next)
    }

    fn rebuild_overlay(&mut self) {
        self.overlay_inodes.clear();
        self.overlay_dirents.clear();
        if let Some(ref batch) = self.pending_batch {
            for m in &batch.mutations {
                apply_op_to_overlay(
                    &self.engine,
                    &mut self.overlay_inodes,
                    &mut self.overlay_dirents,
                    &m.op,
                );
            }
        }
        for m in &self.next_batch {
            apply_op_to_overlay(
                &self.engine,
                &mut self.overlay_inodes,
                &mut self.overlay_dirents,
                &m.op,
            );
        }
    }

    fn effective_dir_entry(&self, parent: InodeId, name: &str) -> Option<DirEntry> {
        let key = (parent, name.to_string());
        if let Some(entry) = self.overlay_dirents.get(&key) {
            return entry.clone();
        }
        self.engine.dir_entries.get(&key).cloned()
    }

    fn effective_inode_exists(&self, id: InodeId) -> Option<InodeKind> {
        if let Some(node) = self.overlay_inodes.get(&id) {
            return node.as_ref().map(|n| n.kind);
        }
        self.engine.inodes.get(&id).map(|n| n.kind)
    }

    fn effective_dir_has_children(&self, dir: InodeId) -> bool {
        let start = (dir, String::new());
        for ((p, name), _) in self.engine.dir_entries.range(start..) {
            if *p != dir {
                break;
            }
            if self
                .overlay_dirents
                .get(&(dir, name.clone()))
                .is_none_or(Option::is_some)
            {
                return true;
            }
        }
        self.overlay_dirents
            .iter()
            .any(|((p, _), entry)| *p == dir && entry.is_some())
    }

    fn effective_inode(&self, inode: InodeId) -> Option<Inode> {
        if let Some(node) = self.overlay_inodes.get(&inode) {
            return node.clone();
        }
        self.engine.inodes.get(&inode).cloned()
    }

    /// Validate a hot-path mutation against current in-memory + pending state
    /// and append it to `next_batch`. Returns `Ok(())` on enqueue.
    pub fn enqueue_mutation(
        &mut self,
        req: FsRequest,
        target: ReplyTarget,
        now_ms: u64,
    ) -> Result<(), FsError> {
        if self.frozen {
            return Err(FsError::InvalidState(format!(
                "shard {} is frozen for merge",
                self.engine.shard_id
            )));
        }
        let (op, response, heat_dir) = match req {
            FsRequest::Mkdir {
                parent,
                name,
                meta,
                settings,
                ..
            } => {
                match self.effective_inode_exists(parent) {
                    Some(InodeKind::Dir) => {}
                    Some(_) => return Err(FsError::NotADir(parent)),
                    None => return Err(FsError::InodeNotFound(parent)),
                }
                if self.effective_dir_entry(parent, &name).is_some() {
                    return Err(FsError::AlreadyExists { parent, name });
                }
                let inode = self.alloc_virtual_inode()?;
                let op = WalOp::Mkdir {
                    parent,
                    name,
                    inode,
                    meta: InodeMeta::new(meta.uid, meta.gid, meta.mode, now_ms),
                    settings,
                };
                (op, FsResponse::Mkdir(inode), parent)
            }
            FsRequest::Create {
                parent,
                name,
                meta,
                now_ms: req_now,
                ..
            } => {
                match self.effective_inode_exists(parent) {
                    Some(InodeKind::Dir) => {}
                    Some(_) => return Err(FsError::NotADir(parent)),
                    None => return Err(FsError::InodeNotFound(parent)),
                }
                if self.effective_dir_entry(parent, &name).is_some() {
                    return Err(FsError::AlreadyExists { parent, name });
                }
                let inode = self.alloc_virtual_inode()?;
                let op = WalOp::Create {
                    parent,
                    name,
                    inode,
                    meta: InodeMeta::new(meta.uid, meta.gid, meta.mode, req_now),
                    settings: None,
                };
                (op, FsResponse::Create(inode), parent)
            }
            FsRequest::Unlink { parent, name, .. } => {
                let inode = match self.effective_dir_entry(parent, &name) {
                    Some(DirEntry::Inode(id)) => id,
                    Some(DirEntry::Delegation {
                        child_shard,
                        child_root_inode,
                    }) => {
                        return Err(FsError::Delegated {
                            parent,
                            name,
                            child_shard,
                            child_root_inode,
                        });
                    }
                    None => return Err(FsError::NotFound { parent, name }),
                };
                match self.effective_inode_exists(inode) {
                    Some(InodeKind::File) => {}
                    Some(_) => return Err(FsError::NotAFile(inode)),
                    None => return Err(FsError::InodeNotFound(inode)),
                }
                let chunks = self
                    .effective_inode(inode)
                    .map(|n| n.extents.iter().map(|e| e.chunk_id).collect())
                    .unwrap_or_default();
                let op = WalOp::Unlink {
                    parent,
                    name,
                    inode,
                };
                (op, FsResponse::Unlink(chunks), parent)
            }
            FsRequest::Rmdir { parent, name, .. } => {
                let inode = match self.effective_dir_entry(parent, &name) {
                    Some(DirEntry::Inode(id)) => id,
                    Some(DirEntry::Delegation {
                        child_shard,
                        child_root_inode,
                    }) => {
                        return Err(FsError::Delegated {
                            parent,
                            name,
                            child_shard,
                            child_root_inode,
                        });
                    }
                    None => return Err(FsError::NotFound { parent, name }),
                };
                match self.effective_inode_exists(inode) {
                    Some(InodeKind::Dir) => {}
                    Some(_) => return Err(FsError::NotADir(inode)),
                    None => return Err(FsError::InodeNotFound(inode)),
                }
                if self.effective_dir_has_children(inode) {
                    return Err(FsError::DirNotEmpty(inode));
                }
                let op = WalOp::Rmdir {
                    parent,
                    name,
                    inode,
                };
                (op, FsResponse::Rmdir, parent)
            }
            FsRequest::Rename {
                old_parent,
                old_name,
                new_parent,
                new_name,
                ..
            } => {
                let inode = match self.effective_dir_entry(old_parent, &old_name) {
                    Some(DirEntry::Inode(id)) => id,
                    Some(DirEntry::Delegation {
                        child_shard,
                        child_root_inode,
                    }) => {
                        return Err(FsError::Delegated {
                            parent: old_parent,
                            name: old_name,
                            child_shard,
                            child_root_inode,
                        });
                    }
                    None => {
                        return Err(FsError::NotFound {
                            parent: old_parent,
                            name: old_name,
                        });
                    }
                };
                match self.effective_inode_exists(new_parent) {
                    Some(InodeKind::Dir) => {}
                    Some(_) => return Err(FsError::NotADir(new_parent)),
                    None => return Err(FsError::InodeNotFound(new_parent)),
                }
                let src_kind = self
                    .effective_inode_exists(inode)
                    .ok_or(FsError::InodeNotFound(inode))?;
                let is_self_rename = old_parent == new_parent && old_name == new_name;
                let replaced_inode = if is_self_rename {
                    None
                } else {
                    match self.effective_dir_entry(new_parent, &new_name) {
                        None => None,
                        Some(DirEntry::Inode(existing_id))
                            if existing_id != inode
                                && src_kind == InodeKind::File
                                && self.effective_inode_exists(existing_id)
                                    == Some(InodeKind::File) =>
                        {
                            Some(existing_id)
                        }
                        Some(DirEntry::Inode(existing_id)) if existing_id == inode => None,
                        Some(_) => {
                            return Err(FsError::AlreadyExists {
                                parent: new_parent,
                                name: new_name,
                            });
                        }
                    }
                };
                if !is_self_rename && src_kind == InodeKind::Dir {
                    let mut cur = Some(new_parent);
                    while let Some(id) = cur {
                        if id == inode {
                            return Err(FsError::InvalidState(
                                "cannot rename directory into its own subtree".into(),
                            ));
                        }
                        cur = self.effective_inode(id).and_then(|n| n.parent);
                    }
                }
                let replaced_extents = replaced_inode
                    .and_then(|id| self.effective_inode(id))
                    .map(|n| n.extents)
                    .unwrap_or_default();
                let op = WalOp::Rename {
                    src_parent: old_parent,
                    src_name: old_name,
                    dst_parent: new_parent,
                    dst_name: new_name,
                    inode,
                    now_ms,
                    replaced_inode,
                };
                (op, FsResponse::Rename(replaced_extents), old_parent)
            }
            FsRequest::SetPerms {
                inode,
                uid,
                gid,
                mode,
                mtime_ms,
                ..
            } => {
                if self.effective_inode_exists(inode).is_none() {
                    return Err(FsError::InodeNotFound(inode));
                }
                let op = WalOp::SetPerms {
                    inode,
                    uid,
                    gid,
                    mode: mode as u16,
                    now_ms: mtime_ms,
                };
                (op, FsResponse::SetPerms, inode)
            }
            FsRequest::SetDirSettings { dir, settings, .. } => {
                if self.effective_inode_exists(dir).is_none() {
                    return Err(FsError::InodeNotFound(dir));
                }
                let op = WalOp::SetDirSettings {
                    inode: dir,
                    settings,
                    now_ms,
                };
                (op, FsResponse::SetDirSettings, dir)
            }
            FsRequest::CommitRollingAppend {
                inode,
                extent,
                mtime_ms,
                ..
            } => {
                let node = self
                    .effective_inode(inode)
                    .ok_or(FsError::InodeNotFound(inode))?;
                if node.kind != InodeKind::File {
                    return Err(FsError::NotAFile(inode));
                }
                if extent.file_offset != node.meta.size {
                    return Err(FsError::InvalidAppendOffset {
                        expected: node.meta.size,
                        got: extent.file_offset,
                    });
                }
                let new_size = node.meta.size.checked_add(extent.len).ok_or_else(|| {
                    FsError::InvalidState(format!(
                        "file size overflow for inode {inode}: {} + {}",
                        node.meta.size, extent.len
                    ))
                })?;
                let op = WalOp::CommitRollingAppend {
                    inode,
                    extent,
                    new_size,
                    now_ms: mtime_ms,
                };
                (op, FsResponse::CommitRollingAppend, inode)
            }
            FsRequest::CommitTailAppend {
                inode,
                new_size,
                mtime_ms,
                ..
            } => {
                let node = self
                    .effective_inode(inode)
                    .ok_or(FsError::InodeNotFound(inode))?;
                if node.kind != InodeKind::File {
                    return Err(FsError::NotAFile(inode));
                }
                let tail = node.extents.last().ok_or(FsError::TailSealed(inode))?;
                if tail.sealed {
                    return Err(FsError::TailSealed(inode));
                }
                let added = new_size.saturating_sub(node.meta.size);
                let new_tail_len = tail.len + added;
                let op = WalOp::CommitTailAppend {
                    inode,
                    new_tail_len,
                    new_size: node.meta.size + added,
                    now_ms: mtime_ms,
                };
                (op, FsResponse::CommitTailAppend, inode)
            }
            FsRequest::SealFile {
                inode, mtime_ms, ..
            } => {
                let node = self
                    .effective_inode(inode)
                    .ok_or(FsError::InodeNotFound(inode))?;
                if node.kind != InodeKind::File {
                    return Err(FsError::NotAFile(inode));
                }
                let op = WalOp::SealFile {
                    inode,
                    now_ms: mtime_ms,
                };
                (op, FsResponse::SealFile, inode)
            }
            FsRequest::ReplaceExtents {
                inode,
                expected_extents_len,
                new_extents,
                now_ms: req_now,
                ..
            } => {
                let node = self
                    .effective_inode(inode)
                    .ok_or(FsError::InodeNotFound(inode))?;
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
                let old_extents = node.extents;
                let op = WalOp::ReplaceExtents {
                    inode,
                    expected_extents_len,
                    new_extents,
                    now_ms: req_now,
                };
                (op, FsResponse::ReplaceExtents(old_extents), inode)
            }
            _ => {
                return Err(FsError::InvalidState(
                    "non-WAL request passed to enqueue_mutation".into(),
                ));
            }
        };

        self.heat.record_op(heat_dir, now_ms);
        let wal_bytes = crate::disk_codec::encode_wal_op_packed(&op)?;
        apply_op_to_overlay(
            &self.engine,
            &mut self.overlay_inodes,
            &mut self.overlay_dirents,
            &op,
        );
        self.next_batch.push(PendingMutation {
            op,
            target,
            response,
            wal_bytes,
        });
        Ok(())
    }

    /// If no WAL append is currently in flight and `next_batch` is non-empty,
    /// encode a single `morze_log` batch frame and submit one non-blocking
    /// `AsyncSnodeClient::submit_append_replicated` RPC.
    ///
    /// Returns `Ok(Some(op_id))` when a batch was submitted, `Ok(None)` when
    /// idle/already in-flight/segment rollover needed, or `Err` on submit failure.
    pub fn try_flush_next_batch(
        &mut self,
        snode: &mut AsyncSnodeClient,
        now_ms: u64,
    ) -> Result<Option<AsyncSnodeOpId>, SnodeClientError> {
        if self.pending_batch.is_some() || self.next_batch.is_empty() {
            return Ok(None);
        }
        let Some(writer) = self.engine.log_writer.as_ref() else {
            return Ok(None);
        };
        let Some(seg) = writer.manifest().segments.last() else {
            return Ok(None);
        };
        let pool_id = seg.pool_id;
        let chunk_id = seg.chunk_id;
        let epoch = writer.epoch();
        let base_lsn = writer.next_lsn();
        let expected_offset = self.engine.active_wal_offset();

        self.frame_buf.clear();
        let mut take_count = 0usize;
        for (idx, m) in self.next_batch.iter().enumerate() {
            let before = self.frame_buf.len();
            if let Err(err) =
                encode_into(&mut self.frame_buf, epoch, base_lsn + idx as u64, &m.wal_bytes)
            {
                self.frame_buf.clear();
                return Err(SnodeClientError::Submit(format!(
                    "encode WAL batch record failed: {err}"
                )));
            }
            if self.frame_buf.len() > DEFAULT_MAX_RPC_BYTES
                || expected_offset.saturating_add(self.frame_buf.len() as u64)
                    >= DEFAULT_MAX_SEGMENT_BYTES
            {
                self.frame_buf.truncate(before);
                break;
            }
            take_count += 1;
        }
        if take_count == 0 {
            self.frame_buf.clear();
            return Ok(None);
        }

        let op_id = match snode.submit_append_replicated(
            pool_id,
            chunk_id,
            expected_offset,
            &self.frame_buf,
            &self.wal_prot,
            now_ms,
        ) {
            Ok(id) => id,
            Err(err) => {
                self.frame_buf.clear();
                return Err(err);
            }
        };
        let frame = std::mem::take(&mut self.frame_buf);
        let prepared = PreparedAppend {
            pool_id,
            chunk_id,
            expected_offset,
            frame,
            lsn: base_lsn + (take_count as u64) - 1,
        };
        let mutations: Vec<PendingMutation> = self.next_batch.drain(..take_count).collect();
        self.pending_batch = Some(InFlightBatch {
            op_id,
            mutations,
            prepared,
            retried: false,
        });
        Ok(Some(op_id))
    }

    /// Re-encode the failed in-flight batch for a freshly rolled WAL segment at
    /// `offset = 0` and resubmit it once (`retried = true`).
    ///
    /// On submit error, failed mutations are pushed back to the front of
    /// `next_batch` so subsequent error handling fails every waiting client.
    pub fn retry_pending_on_new_segment(
        &mut self,
        snode: &mut AsyncSnodeClient,
        now_ms: u64,
    ) -> Result<Option<AsyncSnodeOpId>, SnodeClientError> {
        let Some(batch) = self.pending_batch.take() else {
            return Ok(None);
        };
        if batch.retried {
            self.pending_batch = Some(batch);
            return Ok(None);
        }
        let Some(writer) = self.engine.log_writer.as_ref() else {
            self.prepend_next_batch(batch.mutations);
            return Ok(None);
        };
        let Some(seg) = writer.manifest().segments.last() else {
            self.prepend_next_batch(batch.mutations);
            return Ok(None);
        };
        let pool_id = seg.pool_id;
        let chunk_id = seg.chunk_id;
        let epoch = writer.epoch();
        let base_lsn = writer.next_lsn();
        let expected_offset = self.engine.active_wal_offset();

        self.frame_buf.clear();
        for (idx, m) in batch.mutations.iter().enumerate() {
            if let Err(err) =
                encode_into(&mut self.frame_buf, epoch, base_lsn + idx as u64, &m.wal_bytes)
            {
                self.frame_buf.clear();
                self.prepend_next_batch(batch.mutations);
                return Err(SnodeClientError::Submit(format!(
                    "encode WAL retry record failed: {err}"
                )));
            }
        }
        let op_id = match snode.submit_append_replicated(
            pool_id,
            chunk_id,
            expected_offset,
            &self.frame_buf,
            &self.wal_prot,
            now_ms,
        ) {
            Ok(id) => id,
            Err(err) => {
                self.frame_buf.clear();
                self.prepend_next_batch(batch.mutations);
                return Err(err);
            }
        };
        let frame = std::mem::take(&mut self.frame_buf);
        let lsn = base_lsn + (batch.mutations.len() as u64).saturating_sub(1);
        let prepared = PreparedAppend {
            pool_id,
            chunk_id,
            expected_offset,
            frame,
            lsn,
        };
        self.pending_batch = Some(InFlightBatch {
            op_id,
            mutations: batch.mutations,
            prepared,
            retried: true,
        });
        Ok(Some(op_id))
    }

    fn prepend_next_batch(&mut self, mut mutations: Vec<PendingMutation>) {
        if !self.next_batch.is_empty() {
            mutations.append(&mut self.next_batch);
        }
        self.next_batch = mutations;
    }

    /// Commit the in-flight batch after `AsyncSnodeClient` returns quorum ack.
    /// Applies every op in `pending_batch` to memory and `HotCache`, advances
    /// `LogWriter`, and returns all client replies to complete.
    pub fn complete_pending_ok(&mut self, new_len: u64) -> BatchOutcome {
        let Some(batch) = self.pending_batch.take() else {
            return BatchOutcome {
                replies: Vec::new(),
                evict_shard: false,
                lsm_mirror_errors: 0,
            };
        };

        let mut replies = std::mem::take(&mut self.replies_buf);
        replies.clear();
        let base_lsn = batch
            .prepared
            .lsn
            .saturating_sub(batch.mutations.len().saturating_sub(1) as u64);
        let mut mirror_errors = 0u64;
        for (idx, m) in batch.mutations.into_iter().enumerate() {
            let lsn = base_lsn + idx as u64;
            if apply_and_mirror_wal_op(
                &mut self.engine,
                &mut self.hot_cache,
                self.lsm.as_mut(),
                lsn,
                &m.op,
            )
            .is_err()
            {
                self.lsm_mirror_errors = self.lsm_mirror_errors.saturating_add(1);
                self.lsm_degraded = true;
                mirror_errors = mirror_errors.saturating_add(1);
            }
            replies.push((m.target, Reply::ok(m.response.to_capnp())));
        }
        self.engine.applied_lsn = batch.prepared.lsn + 1;
        if let Some(writer) = self.engine.log_writer.as_mut() {
            writer.commit_prepared_append(&batch.prepared, new_len);
        }
        self.frame_buf = batch.prepared.frame;
        self.frame_buf.clear();
        if self.next_batch.is_empty() {
            self.virtual_next_inode = None;
            self.overlay_inodes.clear();
            self.overlay_dirents.clear();
        } else {
            self.rebuild_overlay();
        }
        let evict_shard = mirror_errors > 0 && self.max_cached_inodes.is_some();
        BatchOutcome {
            replies,
            evict_shard,
            lsm_mirror_errors: mirror_errors,
        }
    }

    /// Fail all waiting RPCs in `pending_batch` and `next_batch` on WAL error.
    pub fn complete_pending_err(&mut self, err: &SnodeClientError) -> BatchOutcome {
        let code = match err {
            SnodeClientError::Rpc { code, .. }
                if *code == CODE_SEALED || *code == CODE_STALE_EPOCH =>
            {
                CODE_NOT_OWNER
            }
            _ => CODE_FS_ERR,
        };
        let msg = err.to_string();
        let mut replies = Vec::new();
        if let Some(batch) = self.pending_batch.take() {
            for m in batch.mutations {
                replies.push((m.target, Reply::err_owned(code, msg.clone())));
            }
            self.frame_buf = batch.prepared.frame;
            self.frame_buf.clear();
        }
        for m in self.next_batch.drain(..) {
            replies.push((m.target, Reply::err_owned(code, msg.clone())));
        }
        self.virtual_next_inode = None;
        self.overlay_inodes.clear();
        self.overlay_dirents.clear();
        self.hot_cache.clear();
        self.clear_clock_state();
        BatchOutcome {
            replies,
            evict_shard: true,
            lsm_mirror_errors: 0,
        }
    }

    /// Fail all waiting RPCs when the shard lease is lost.
    pub fn fail_all_pending(&mut self, code: u16, msg: &str) -> Vec<(ReplyTarget, Reply)> {
        let mut replies = Vec::new();
        if let Some(batch) = self.pending_batch.take() {
            for m in batch.mutations {
                replies.push((m.target, Reply::err_owned(code, msg.to_string())));
            }
            self.frame_buf = batch.prepared.frame;
            self.frame_buf.clear();
        }
        for m in self.next_batch.drain(..) {
            replies.push((m.target, Reply::err_owned(code, msg.to_string())));
        }
        self.virtual_next_inode = None;
        self.overlay_inodes.clear();
        self.overlay_dirents.clear();
        self.hot_cache.clear();
        self.clear_clock_state();
        replies
    }
}

fn apply_op_to_overlay(
    engine: &ShardEngine,
    overlay_inodes: &mut HashMap<InodeId, Option<Inode>>,
    overlay_dirents: &mut HashMap<(InodeId, String), Option<DirEntry>>,
    op: &WalOp,
) {
    let mut target = OverlayTarget {
        engine,
        overlay_inodes,
        overlay_dirents,
    };
    dispatch_wal_op(&mut target, op);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lsm_store::LsmStoreConfig;

    fn make_test_shard(with_lsm: bool) -> LsmShard {
        let mut engine = ShardEngine {
            shard_id: 1,
            root_inode: 1,
            meta_pool_id: 1,
            leader_lfsnode: 1,
            lease_epoch: 1,
            log_writer: None,
            applied_lsn: 0,
            next_inode: 2,
            inode_hi: 1000,
            inodes: BTreeMap::new(),
            dir_entries: BTreeMap::new(),
        };
        let root_meta = InodeMeta::new(0, 0, 0o755, 10);
        engine
            .inodes
            .insert(1, Inode::new_dir(1, None, root_meta, None));
        let shard = LsmShard::new(engine);
        if with_lsm {
            let lsm = LsmMetadataStore::new(LsmStoreConfig::new(1, 1)).expect("new lsm");
            shard.with_lsm(lsm)
        } else {
            shard
        }
    }

    fn dummy_target() -> ReplyTarget {
        ReplyTarget {
            from_lane: None,
            peer_key: 1,
            request_id: 1,
            client_req_id: 0,
            shard_id: 1,
        }
    }

    #[test]
    fn rmdir_accounts_for_pending_unlink_and_rename() {
        let mut shard = make_test_shard(false);
        // Seed directory 2 under root 1 containing file 3 ("a") and empty dir 4 under root 1.
        shard
            .engine
            .inodes
            .insert(2, Inode::new_dir(2, Some(1), InodeMeta::new(0, 0, 0o755, 1), None));
        shard
            .engine
            .dir_entries
            .insert((1, "d1".into()), DirEntry::Inode(2));
        shard
            .engine
            .inodes
            .insert(3, Inode::new_file(3, 2, InodeMeta::new(0, 0, 0o644, 1), None));
        shard
            .engine
            .dir_entries
            .insert((2, "f1".into()), DirEntry::Inode(3));
        shard
            .engine
            .inodes
            .insert(4, Inode::new_dir(4, Some(1), InodeMeta::new(0, 0, 0o755, 1), None));
        shard
            .engine
            .dir_entries
            .insert((1, "d2".into()), DirEntry::Inode(4));
        shard.engine.next_inode = 5;

        // Without unlinking "f1", rmdir("d1") fails with DirNotEmpty.
        let err = shard
            .enqueue_mutation(
                FsRequest::Rmdir {
                    shard_id: 1,
                    parent: 1,
                    name: "d1".into(),
                    request_id: 0,
                },
                dummy_target(),
                2,
            )
            .unwrap_err();
        assert!(matches!(err, FsError::DirNotEmpty(2)));

        // Pending unlink of "f1" clears d1 so rmdir("d1") succeeds.
        shard
            .enqueue_mutation(
                FsRequest::Unlink {
                    shard_id: 1,
                    parent: 2,
                    name: "f1".into(),
                    request_id: 0,
                },
                dummy_target(),
                3,
            )
            .expect("unlink f1");
        shard
            .enqueue_mutation(
                FsRequest::Rmdir {
                    shard_id: 1,
                    parent: 1,
                    name: "d1".into(),
                    request_id: 0,
                },
                dummy_target(),
                4,
            )
            .expect("rmdir d1 after pending unlink");

        // Create file "f2" under root, rename it into "d2" -> rmdir("d2") must fail.
        shard
            .enqueue_mutation(
                FsRequest::Create {
                    shard_id: 1,
                    parent: 1,
                    name: "f2".into(),
                    meta: InodeMeta::new(0, 0, 0o644, 5),
                    now_ms: 5,
                    request_id: 0,
                },
                dummy_target(),
                5,
            )
            .expect("create f2");
        shard
            .enqueue_mutation(
                FsRequest::Rename {
                    shard_id: 1,
                    old_parent: 1,
                    old_name: "f2".into(),
                    new_parent: 4,
                    new_name: "moved".into(),
                    request_id: 0,
                },
                dummy_target(),
                6,
            )
            .expect("rename f2 into d2");
        let err = shard
            .enqueue_mutation(
                FsRequest::Rmdir {
                    shard_id: 1,
                    parent: 1,
                    name: "d2".into(),
                    request_id: 0,
                },
                dummy_target(),
                7,
            )
            .unwrap_err();
        assert!(matches!(err, FsError::DirNotEmpty(4)));

        // Rename "moved" back out of "d2" -> rmdir("d2") succeeds.
        shard
            .enqueue_mutation(
                FsRequest::Rename {
                    shard_id: 1,
                    old_parent: 4,
                    old_name: "moved".into(),
                    new_parent: 1,
                    new_name: "f2_back".into(),
                    request_id: 0,
                },
                dummy_target(),
                8,
            )
            .expect("rename moved back out");
        shard
            .enqueue_mutation(
                FsRequest::Rmdir {
                    shard_id: 1,
                    parent: 1,
                    name: "d2".into(),
                    request_id: 0,
                },
                dummy_target(),
                9,
            )
            .expect("rmdir d2 after rename out");
    }

    #[test]
    fn delegation_ops_update_overlay_and_lsm() {
        let mut shard = make_test_shard(true);
        shard
            .engine
            .inodes
            .insert(10, Inode::new_dir(10, Some(1), InodeMeta::new(0, 0, 0o755, 1), None));
        shard
            .engine
            .dir_entries
            .insert((1, "sub".into()), DirEntry::Inode(10));
        shard
            .engine
            .inodes
            .insert(11, Inode::new_file(11, 10, InodeMeta::new(0, 0, 0o644, 1), None));
        shard
            .engine
            .dir_entries
            .insert((10, "child".into()), DirEntry::Inode(11));

        let install = WalOp::InstallDelegation {
            parent: 1,
            name: "sub".into(),
            child_shard: 2,
            child_root_inode: 10,
            removed_inodes: vec![10, 11],
        };
        apply_op_to_overlay(
            &shard.engine,
            &mut shard.overlay_inodes,
            &mut shard.overlay_dirents,
            &install,
        );
        assert_eq!(
            shard.effective_dir_entry(1, "sub"),
            Some(DirEntry::Delegation {
                child_shard: 2,
                child_root_inode: 10
            })
        );
        assert_eq!(shard.effective_inode_exists(10), None);
        assert_eq!(shard.effective_inode_exists(11), None);
        assert!(!shard.effective_dir_has_children(10));

        // Commit InstallDelegation to engine + cache + LSM.
        apply_and_mirror_wal_op(
            &mut shard.engine,
            &mut shard.hot_cache,
            shard.lsm.as_mut(),
            1,
            &install,
        )
        .expect("mirror install delegation");
        assert!(matches!(
            shard.engine.dir_entries.get(&(1, "sub".into())),
            Some(DirEntry::Delegation {
                child_shard: 2,
                child_root_inode: 10
            })
        ));
        assert!(!shard.engine.inodes.contains_key(&10));
        assert!(!shard.engine.dir_entries.contains_key(&(10, "child".into())));

        // Verify RemoveDelegationAndImport restores inodes & dirents in overlay and LSM.
        let imported_root = Inode::new_dir(10, None, InodeMeta::new(0, 0, 0o755, 2), None);
        let imported_file = Inode::new_file(11, 10, InodeMeta::new(0, 0, 0o644, 2), None);
        let remove = WalOp::RemoveDelegationAndImport {
            parent: 1,
            name: "sub".into(),
            inodes: vec![imported_root, imported_file],
            dir_entries: vec![((10, "child".into()), DirEntry::Inode(11))],
        };
        shard.overlay_inodes.clear();
        shard.overlay_dirents.clear();
        apply_op_to_overlay(
            &shard.engine,
            &mut shard.overlay_inodes,
            &mut shard.overlay_dirents,
            &remove,
        );
        assert_eq!(shard.effective_dir_entry(1, "sub"), Some(DirEntry::Inode(10)));
        assert_eq!(
            shard.effective_inode(10).and_then(|n| n.parent),
            Some(1)
        );
        assert!(shard.effective_dir_has_children(10));

        apply_and_mirror_wal_op(
            &mut shard.engine,
            &mut shard.hot_cache,
            shard.lsm.as_mut(),
            2,
            &remove,
        )
        .expect("mirror remove delegation");
        assert_eq!(
            shard.engine.dir_entries.get(&(1, "sub".into())),
            Some(&DirEntry::Inode(10))
        );
        assert_eq!(shard.engine.inodes.get(&10).and_then(|n| n.parent), Some(1));
        assert_eq!(
            shard.engine.dir_entries.get(&(10, "child".into())),
            Some(&DirEntry::Inode(11))
        );
    }

    #[test]
    fn invalidate_lsm_clears_lsm_and_hot_cache_and_marks_degraded() {
        let mut engine = ShardEngine {
            shard_id: 1,
            root_inode: 1,
            meta_pool_id: 0,
            leader_lfsnode: 0,
            lease_epoch: 1,
            log_writer: None,
            applied_lsn: 0,
            next_inode: 2,
            inode_hi: 100,
            inodes: BTreeMap::new(),
            dir_entries: BTreeMap::new(),
        };
        let child = Inode::new_file(10, 1, InodeMeta::new(0, 0, 0o644, 0), None);
        engine.inodes.insert(10, child.clone());
        engine.dir_entries.insert((1, "f".into()), DirEntry::Inode(10));

        let mut shard = LsmShard::new(engine);
        let lsm = LsmMetadataStore::new(crate::lsm_store::LsmStoreConfig::new(1, 0))
            .expect("create LsmMetadataStore");
        shard = shard.with_lsm(lsm);
        shard.hot_cache.put_inode(child);
        shard.hot_cache.put_dirent(1, "f".into(), DirEntry::Inode(10));
        shard.overlay_inodes.insert(99, None);
        shard.overlay_dirents.insert((1, "ov".into()), None);
        shard.virtual_next_inode = Some(50);

        shard.invalidate_lsm();

        assert!(shard.lsm.is_none());
        assert!(shard.lsm_degraded);
        assert!(shard.hot_cache.get_inode(10).is_none());
        assert!(shard.hot_cache.get_dirent(1, "f").is_none());
        assert!(shard.overlay_inodes.is_empty());
        assert!(shard.overlay_dirents.is_empty());
        assert!(shard.virtual_next_inode.is_none());
        assert!(!shard.lsm_should_flush());
        assert!(!shard.lsm_needs_compaction());
    }

    #[test]
    fn rename_self_preserves_file_and_dir_and_rejects_missing_or_delegated() {
        let mut shard = make_test_shard(false);
        let mut file = Inode::new_file(2, 1, InodeMeta::new(0, 0, 0o644, 1), None);
        file.meta.size = 4096;
        file.extents.push(crate::model::FileExtent {
            file_offset: 0,
            pool_id: 1,
            chunk_id: 99,
            chunk_offset: 0,
            len: 4096,
            protection: crate::model::FsProtectionSpec::Replicate { n: 1, w: 1 },
            sealed: true,
        });
        shard.engine.inodes.insert(2, file);
        shard
            .engine
            .dir_entries
            .insert((1, "a".into()), DirEntry::Inode(2));
        shard
            .engine
            .inodes
            .insert(3, Inode::new_dir(3, Some(1), InodeMeta::new(0, 0, 0o755, 1), None));
        shard
            .engine
            .dir_entries
            .insert((1, "d".into()), DirEntry::Inode(3));
        shard.engine.dir_entries.insert(
            (1, "del".into()),
            DirEntry::Delegation {
                child_shard: 7,
                child_root_inode: 70,
            },
        );
        shard.engine.next_inode = 4;

        // Self-rename on file succeeds as a no-op without setting replaced_inode.
        shard
            .enqueue_mutation(
                FsRequest::Rename {
                    shard_id: 1,
                    old_parent: 1,
                    old_name: "a".into(),
                    new_parent: 1,
                    new_name: "a".into(),
                    request_id: 0,
                },
                dummy_target(),
                20,
            )
            .expect("rename(a, a) succeeds");
        assert_eq!(shard.next_batch.len(), 1);
        match &shard.next_batch[0].op {
            WalOp::Rename { replaced_inode, .. } => assert_eq!(*replaced_inode, None),
            other => panic!("expected Rename WAL op, got {other:?}"),
        }
        assert_eq!(shard.effective_dir_entry(1, "a"), Some(DirEntry::Inode(2)));
        let preserved = shard.effective_inode(2).expect("file 2 preserved");
        assert_eq!(preserved.meta.size, 4096);
        assert_eq!(preserved.extents.len(), 1);
        assert_eq!(preserved.extents[0].chunk_id, 99);

        // Apply the queued Rename op to engine state and verify inode 2 is intact.
        let op = shard.next_batch[0].op.clone();
        apply_and_mirror_wal_op(
            &mut shard.engine,
            &mut shard.hot_cache,
            shard.lsm.as_mut(),
            1,
            &op,
        )
        .expect("apply");
        assert_eq!(shard.engine.inodes.get(&2).map(|n| n.meta.size), Some(4096));
        assert_eq!(
            shard.engine.dir_entries.get(&(1, "a".into())),
            Some(&DirEntry::Inode(2))
        );

        // Self-rename on directory succeeds without triggering cycle error.
        shard
            .enqueue_mutation(
                FsRequest::Rename {
                    shard_id: 1,
                    old_parent: 1,
                    old_name: "d".into(),
                    new_parent: 1,
                    new_name: "d".into(),
                    request_id: 0,
                },
                dummy_target(),
                21,
            )
            .expect("rename(d, d) succeeds");

        // Self-rename on missing entry returns NotFound.
        let err = shard
            .enqueue_mutation(
                FsRequest::Rename {
                    shard_id: 1,
                    old_parent: 1,
                    old_name: "missing".into(),
                    new_parent: 1,
                    new_name: "missing".into(),
                    request_id: 0,
                },
                dummy_target(),
                22,
            )
            .unwrap_err();
        assert!(matches!(err, FsError::NotFound { parent: 1, .. }));

        // Self-rename on delegated entry returns Delegated.
        let err = shard
            .enqueue_mutation(
                FsRequest::Rename {
                    shard_id: 1,
                    old_parent: 1,
                    old_name: "del".into(),
                    new_parent: 1,
                    new_name: "del".into(),
                    request_id: 0,
                },
                dummy_target(),
                23,
            )
            .unwrap_err();
        assert!(matches!(err, FsError::Delegated { child_shard: 7, .. }));
    }

    #[test]
    fn commit_rolling_append_rejects_overflow() {
        let mut shard = make_test_shard(false);
        let mut file = Inode::new_file(2, 1, InodeMeta::new(0, 0, 0o644, 1), None);
        file.meta.size = u64::MAX - 10;
        shard.engine.inodes.insert(2, file);
        shard
            .engine
            .dir_entries
            .insert((1, "big".into()), DirEntry::Inode(2));

        let err = shard
            .enqueue_mutation(
                FsRequest::CommitRollingAppend {
                    shard_id: 1,
                    inode: 2,
                    extent: crate::model::FileExtent {
                        file_offset: u64::MAX - 10,
                        pool_id: 1,
                        chunk_id: 55,
                        chunk_offset: 0,
                        len: 20,
                        protection: crate::model::FsProtectionSpec::Replicate { n: 1, w: 1 },
                        sealed: true,
                    },
                    mtime_ms: 100,
                    request_id: 0,
                },
                dummy_target(),
                100,
            )
            .unwrap_err();
        assert!(matches!(err, FsError::InvalidState(_)));
    }

    #[test]
    fn frozen_shard_rejects_mutations() {
        let mut shard = make_test_shard(false);
        shard.frozen = true;
        let err = shard
            .enqueue_mutation(
                FsRequest::Create {
                    shard_id: 1,
                    parent: 1,
                    name: "f".into(),
                    meta: InodeMeta::new(0, 0, 0o644, 1),
                    now_ms: 1,
                    request_id: 0,
                },
                dummy_target(),
                1,
            )
            .unwrap_err();
        assert!(matches!(err, FsError::InvalidState(_)));
    }

    #[test]
    fn rmdir_bounded_range_handles_adjacent_dirs() {
        let mut shard = make_test_shard(false);
        // Dir 10 empty, dirs 9 and 11 non-empty.
        shard
            .engine
            .inodes
            .insert(9, Inode::new_dir(9, Some(1), InodeMeta::new(0, 0, 0o755, 1), None));
        shard
            .engine
            .inodes
            .insert(10, Inode::new_dir(10, Some(1), InodeMeta::new(0, 0, 0o755, 1), None));
        shard
            .engine
            .inodes
            .insert(11, Inode::new_dir(11, Some(1), InodeMeta::new(0, 0, 0o755, 1), None));
        shard
            .engine
            .dir_entries
            .insert((1, "d9".into()), DirEntry::Inode(9));
        shard
            .engine
            .dir_entries
            .insert((1, "d10".into()), DirEntry::Inode(10));
        shard
            .engine
            .dir_entries
            .insert((1, "d11".into()), DirEntry::Inode(11));
        shard
            .engine
            .dir_entries
            .insert((9, "a".into()), DirEntry::Inode(100));
        shard
            .engine
            .dir_entries
            .insert((11, "b".into()), DirEntry::Inode(101));

        // d10 is empty -> rmdir succeeds; d9 and d11 fail with DirNotEmpty.
        assert!(matches!(
            shard.enqueue_mutation(
                FsRequest::Rmdir {
                    shard_id: 1,
                    parent: 1,
                    name: "d9".into(),
                    request_id: 0,
                },
                dummy_target(),
                2,
            ),
            Err(FsError::DirNotEmpty(9))
        ));
        assert!(matches!(
            shard.enqueue_mutation(
                FsRequest::Rmdir {
                    shard_id: 1,
                    parent: 1,
                    name: "d11".into(),
                    request_id: 0,
                },
                dummy_target(),
                3,
            ),
            Err(FsError::DirNotEmpty(11))
        ));
        shard
            .enqueue_mutation(
                FsRequest::Rmdir {
                    shard_id: 1,
                    parent: 1,
                    name: "d10".into(),
                    request_id: 0,
                },
                dummy_target(),
                4,
            )
            .expect("empty dir 10 between non-empty dirs 9 and 11 can be removed");
    }
}
