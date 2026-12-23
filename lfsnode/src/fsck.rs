//! Offline filesystem consistency checker (`lfsck`).
//!
//! Walks `FsShardTable` from `cnode`, replays every non-`Dissolved` shard from
//! `snode`, and verifies:
//!   - unique inode ownership across all active shards,
//!   - valid `Delegation` <-> `parent_shard` / `root_inode` links,
//!   - tree acyclicity within each shard,
//!   - every `FileExtent` chunk exists with sufficient length,
//!   - chunks listed under `fs/pending_gc/*` are protected from premature GC,
//!   - zero leaked metadata chunks in `meta_pool_id`,
//!   - zero leaked data chunks in data pools distinct from `meta_pool_id`.
//!
//! Fails closed on any `Down` storage node, any `cnode` KV/map error, any
//! undecodable shard/log/pending_gc record, any shard replay/checkpoint/WAL
//! error, or any LSM manifest/SST error.

use std::collections::{BTreeMap, BTreeSet};

use cnode::{ChunkId, NodeState, PoolId, ProtectionSpec};
use morze_lsm::{LsmManifest, SstBlock, SstFooter, SstIndex, SST_FOOTER_SIZE};
use serde::{Deserialize, Serialize};

use crate::log_bridge::load_manifest_from_coord;
use crate::lsm_store::{load_lsm_manifest, load_lsm_wal_state};
use crate::model::{DirEntry, FsError, FsProtectionSpec, InodeKind};
use crate::shard::ShardEngine;
use crate::shard_table::{load_shard_table_checked, FsShardId, InodeId, ShardState};
use crate::traits::{CoordClient, ShardStore, StoreError};

/// A chunk reference recorded under `fs/pending_gc/*` in `cnode` KV.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingGcEntry {
    pub pool_id: PoolId,
    pub chunk_id: ChunkId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FsckIssue {
    MissingRootShard,
    ReplayFailed { shard_id: FsShardId, err: String },
    DuplicateInode { inode: InodeId, shards: (FsShardId, FsShardId) },
    BrokenDelegation {
        parent_shard: FsShardId,
        child_shard: FsShardId,
        reason: String,
    },
    MissingExtentChunk {
        shard_id: FsShardId,
        inode: InodeId,
        pool_id: PoolId,
        chunk_id: ChunkId,
    },
    TruncatedExtentChunk {
        shard_id: FsShardId,
        inode: InodeId,
        pool_id: PoolId,
        chunk_id: ChunkId,
        need: u64,
        have: u64,
    },
    ExtentOverflow {
        shard_id: FsShardId,
        inode: InodeId,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: u64,
    },
    LeakedMetaChunk { pool_id: PoolId, chunk_id: ChunkId },
    LeakedDataChunk { pool_id: PoolId, chunk_id: ChunkId },
    InvalidLsmManifest { shard_id: FsShardId, err: String },
    MissingSstChunk {
        shard_id: FsShardId,
        sst_id: u64,
        pool_id: PoolId,
        chunk_id: ChunkId,
    },
    TruncatedSstChunk {
        shard_id: FsShardId,
        sst_id: u64,
        pool_id: PoolId,
        chunk_id: ChunkId,
        need: u64,
        have: u64,
    },
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FsckReport {
    pub shards_checked: usize,
    pub inodes_checked: usize,
    pub issues: Vec<FsckIssue>,
}

impl FsckReport {
    pub fn is_clean(&self) -> bool {
        self.issues.is_empty()
    }
}

fn fs_prot_to_cnode(p: &FsProtectionSpec) -> ProtectionSpec {
    match p {
        FsProtectionSpec::Replicate { n, w } => ProtectionSpec::Replicate { n: *n, w: *w },
        FsProtectionSpec::Ec { k, m, stripe_unit } => ProtectionSpec::Ec {
            k: *k,
            m: *m,
            stripe_unit: *stripe_unit,
        },
        FsProtectionSpec::UniformLrc {
            k,
            l,
            g,
            stripe_unit,
        } => ProtectionSpec::UniformLrc {
            k: *k,
            l: *l,
            g: *g,
            stripe_unit: *stripe_unit,
        },
        FsProtectionSpec::Compose { tail, .. } => fs_prot_to_cnode(tail),
    }
}

/// Validate an [`LsmManifest`] against `store` and return all live SST chunk IDs.
pub fn check_lsm_manifest(
    shard_id: FsShardId,
    pool_id: PoolId,
    manifest: &LsmManifest,
    store: &dyn ShardStore,
    sst_protection: &ProtectionSpec,
    report: &mut FsckReport,
) -> BTreeSet<ChunkId> {
    let mut live_chunks = BTreeSet::new();
    if manifest.levels.is_empty() {
        report.issues.push(FsckIssue::InvalidLsmManifest {
            shard_id,
            err: "manifest has no levels".into(),
        });
        return live_chunks;
    }

    let mut seen_ssts = BTreeSet::new();
    for (level_idx, level) in manifest.levels.iter().enumerate() {
        let mut prev_max: Option<&[u8]> = None;
        for meta in level {
            if !seen_ssts.insert(meta.sst_id) {
                report.issues.push(FsckIssue::InvalidLsmManifest {
                    shard_id,
                    err: format!("duplicate sst_id {}", meta.sst_id),
                });
            }
            if meta.sst_id >= manifest.next_sst_id {
                report.issues.push(FsckIssue::InvalidLsmManifest {
                    shard_id,
                    err: format!(
                        "sst_id {} >= next_sst_id {}",
                        meta.sst_id, manifest.next_sst_id
                    ),
                });
            }
            if meta.min_key > meta.max_key {
                report.issues.push(FsckIssue::InvalidLsmManifest {
                    shard_id,
                    err: format!("sst {} min_key > max_key", meta.sst_id),
                });
            }
            if meta.level as usize != level_idx {
                report.issues.push(FsckIssue::InvalidLsmManifest {
                    shard_id,
                    err: format!(
                        "sst {} level mismatch: meta={}, slot={}",
                        meta.sst_id, meta.level, level_idx
                    ),
                });
            }
            if level_idx > 0 {
                if let Some(prev) = prev_max {
                    if meta.min_key.as_slice() <= prev {
                        report.issues.push(FsckIssue::InvalidLsmManifest {
                            shard_id,
                            err: format!("overlapping L{level_idx} key range at sst {}", meta.sst_id),
                        });
                    }
                }
                prev_max = Some(meta.max_key.as_slice());
            }

            let cid = u128::from(meta.chunk_id);
            live_chunks.insert(cid);
            match store.chunk_len_protected(pool_id, cid, sst_protection) {
                Ok(have) if have < meta.size_bytes => {
                    report.issues.push(FsckIssue::TruncatedSstChunk {
                        shard_id,
                        sst_id: meta.sst_id,
                        pool_id,
                        chunk_id: cid,
                        need: meta.size_bytes,
                        have,
                    });
                }
                Ok(have) => {
                    let footer_len = SST_FOOTER_SIZE as u64;
                    if have >= footer_len {
                        let footer_off = meta.size_bytes.saturating_sub(footer_len);
                        match store.get_range_protected(
                            pool_id,
                            cid,
                            footer_off,
                            SST_FOOTER_SIZE,
                            sst_protection,
                        ) {
                            Ok(fbytes) => match SstFooter::decode(&fbytes) {
                                Ok(footer) => {
                                    let idx_end = footer.index_off.saturating_add(u64::from(footer.index_len));
                                    if idx_end > footer_off {
                                        report.issues.push(FsckIssue::InvalidLsmManifest {
                                            shard_id,
                                            err: format!(
                                                "sst {} index extends past footer",
                                                meta.sst_id
                                            ),
                                        });
                                        continue;
                                    }
                                    match store.get_range_protected(
                                        pool_id,
                                        cid,
                                        footer.index_off,
                                        footer.index_len as usize,
                                        sst_protection,
                                    ) {
                                        Ok(ibytes) => match SstIndex::decode(&ibytes) {
                                            Ok(index) => {
                                                for entry in index.entries() {
                                                    let blk_end = entry
                                                        .offset
                                                        .saturating_add(entry.len as u64);
                                                    if blk_end > footer.index_off {
                                                        report.issues.push(
                                                            FsckIssue::InvalidLsmManifest {
                                                                shard_id,
                                                                err: format!(
                                                                    "sst {} block extends past index",
                                                                    meta.sst_id
                                                                ),
                                                            },
                                                        );
                                                        break;
                                                    }
                                                    match store.get_range_protected(
                                                        pool_id,
                                                        cid,
                                                        entry.offset,
                                                        entry.len as usize,
                                                        sst_protection,
                                                    ) {
                                                        Ok(bbytes) => {
                                                            if let Err(e) =
                                                                SstBlock::decode(&bbytes)
                                                            {
                                                                report.issues.push(
                                                                    FsckIssue::InvalidLsmManifest {
                                                                        shard_id,
                                                                        err: format!(
                                                                            "sst {} corrupt block at {}: {e}",
                                                                            meta.sst_id, entry.offset
                                                                        ),
                                                                    },
                                                                );
                                                                break;
                                                            }
                                                        }
                                                        Err(e) => {
                                                            report.issues.push(
                                                                FsckIssue::InvalidLsmManifest {
                                                                    shard_id,
                                                                    err: format!(
                                                                        "sst {} failed reading block at {}: {e}",
                                                                        meta.sst_id, entry.offset
                                                                    ),
                                                                },
                                                            );
                                                            break;
                                                        }
                                                    }
                                                }
                                            }
                                            Err(e) => {
                                                report.issues.push(FsckIssue::InvalidLsmManifest {
                                                    shard_id,
                                                    err: format!(
                                                        "sst {} corrupt index: {e}",
                                                        meta.sst_id
                                                    ),
                                                });
                                            }
                                        },
                                        Err(e) => {
                                            report.issues.push(FsckIssue::InvalidLsmManifest {
                                                shard_id,
                                                err: format!(
                                                    "sst {} failed reading index: {e}",
                                                    meta.sst_id
                                                ),
                                            });
                                        }
                                    }
                                }
                                Err(e) => {
                                    report.issues.push(FsckIssue::InvalidLsmManifest {
                                        shard_id,
                                        err: format!("sst {} corrupt footer: {e}", meta.sst_id),
                                    });
                                }
                            },
                            Err(e) => {
                                report.issues.push(FsckIssue::InvalidLsmManifest {
                                    shard_id,
                                    err: format!("sst {} failed reading footer: {e}", meta.sst_id),
                                });
                            }
                        }
                    }
                }
                Err(_) => {
                    report.issues.push(FsckIssue::MissingSstChunk {
                        shard_id,
                        sst_id: meta.sst_id,
                        pool_id,
                        chunk_id: cid,
                    });
                }
            }
        }
    }
    live_chunks
}

fn decode_pending_gc_entries(bytes: &[u8]) -> Result<Vec<PendingGcEntry>, String> {
    if let Ok(list) = serde_json::from_slice::<Vec<PendingGcEntry>>(bytes) {
        return Ok(list);
    }
    serde_json::from_slice::<PendingGcEntry>(bytes)
        .map(|one| vec![one])
        .map_err(|e| e.to_string())
}

pub fn check_cluster(coord: &dyn CoordClient, store: &dyn ShardStore) -> FsckReport {
    let mut report = FsckReport::default();
    let map = match coord.get_map() {
        Ok(m) => m,
        Err(e) => {
            report.issues.push(FsckIssue::ReplayFailed {
                shard_id: 0,
                err: e.to_string(),
            });
            return report;
        }
    };

    // Fail closed if any storage node is Down.
    for (&node_id, node) in &map.nodes {
        if node.state == NodeState::Down {
            report.issues.push(FsckIssue::ReplayFailed {
                shard_id: 0,
                err: format!("snode {node_id} is Down; failing closed"),
            });
        }
    }

    let (shards, shard_decode_errors) = match load_shard_table_checked(coord) {
        Ok(res) => res,
        Err(e) => {
            report.issues.push(FsckIssue::ReplayFailed {
                shard_id: 0,
                err: format!("failed loading shard table: {e}"),
            });
            return report;
        }
    };
    for (shard_id, err) in shard_decode_errors {
        report.issues.push(FsckIssue::ReplayFailed { shard_id, err });
    }
    if !shards.contains_key(&0) {
        report.issues.push(FsckIssue::MissingRootShard);
        return report;
    }

    let mut seen_inodes: BTreeMap<InodeId, FsShardId> = BTreeMap::new();
    let mut meta_pools: BTreeSet<PoolId> = BTreeSet::new();
    let mut referenced_meta: BTreeMap<PoolId, BTreeSet<ChunkId>> = BTreeMap::new();
    let mut referenced_data: BTreeMap<PoolId, BTreeSet<ChunkId>> = BTreeMap::new();

    // Protect Layer-2 log manifests stored under `fs/logs/{log_name}`.
    match coord.kv_list("fs/logs/") {
        Ok(entries) => {
            for (key, entry) in entries {
                match morze_log::codec::decode_manifest(&entry.value) {
                    Ok(log_manifest) => {
                        for seg in log_manifest.segments {
                            referenced_meta
                                .entry(seg.pool_id)
                                .or_default()
                                .insert(seg.chunk_id);
                        }
                    }
                    Err(e) => {
                        report.issues.push(FsckIssue::ReplayFailed {
                            shard_id: 0,
                            err: format!("invalid log manifest {key}: {e}"),
                        });
                    }
                }
            }
        }
        Err(e) => {
            report.issues.push(FsckIssue::ReplayFailed {
                shard_id: 0,
                err: format!("failed listing log manifests: {e}"),
            });
        }
    }

    // Protect chunks referenced in `fs/pending_gc/*` and fail closed on decode errors.
    match coord.kv_list("fs/pending_gc/") {
        Ok(entries) => {
            for (key, entry) in entries {
                match decode_pending_gc_entries(&entry.value) {
                    Ok(list) => {
                        for item in list {
                            referenced_data
                                .entry(item.pool_id)
                                .or_default()
                                .insert(item.chunk_id);
                        }
                    }
                    Err(e) => {
                        report.issues.push(FsckIssue::ReplayFailed {
                            shard_id: 0,
                            err: format!("undecodable pending_gc entry {key}: {e}"),
                        });
                    }
                }
            }
        }
        Err(e) => {
            report.issues.push(FsckIssue::ReplayFailed {
                shard_id: 0,
                err: format!("failed listing fs/pending_gc/: {e}"),
            });
        }
    }

    for (&shard_id, rec) in &shards {
        if rec.state == ShardState::Dissolved {
            continue;
        }
        meta_pools.insert(rec.meta_pool_id);
        let meta_set = referenced_meta.entry(rec.meta_pool_id).or_default();
        if let Some(c) = rec.checkpoint_chunk {
            meta_set.insert(c);
        }
        let manifest = match load_manifest_from_coord(coord, shard_id) {
            Ok(m) => m,
            Err(e) => {
                report.issues.push(FsckIssue::ReplayFailed {
                    shard_id,
                    err: e.to_string(),
                });
                continue;
            }
        };
        if let Some(ref m) = manifest {
            for seg in &m.segments {
                referenced_meta
                    .entry(seg.pool_id)
                    .or_default()
                    .insert(seg.chunk_id);
            }
        }
        match load_lsm_wal_state(coord, shard_id) {
            Ok(Some(wal_state)) => {
                referenced_meta
                    .entry(rec.meta_pool_id)
                    .or_default()
                    .insert(wal_state.chunk_id);
            }
            Ok(None) => {}
            Err(e) => {
                report.issues.push(FsckIssue::InvalidLsmManifest {
                    shard_id,
                    err: e.to_string(),
                });
            }
        }
        match load_lsm_manifest(coord, shard_id) {
            Ok(Some(lsm_manifest)) => {
                let sst_prot = map
                    .pools
                    .get(&rec.meta_pool_id)
                    .map(|p| p.policy.default_protection)
                    .unwrap_or(ProtectionSpec::Replicate { n: 3, w: 2 });
                let live_sst_chunks = check_lsm_manifest(
                    shard_id,
                    rec.meta_pool_id,
                    &lsm_manifest,
                    store,
                    &sst_prot,
                    &mut report,
                );
                referenced_meta
                    .entry(rec.meta_pool_id)
                    .or_default()
                    .extend(live_sst_chunks);
            }
            Ok(None) => {}
            Err(e) => {
                report.issues.push(FsckIssue::InvalidLsmManifest {
                    shard_id,
                    err: e.to_string(),
                });
            }
        }

        let engine = match ShardEngine::replay_readonly_manifest(
            rec.shard_id,
            rec.root_inode,
            rec.meta_pool_id,
            rec.checkpoint_chunk,
            manifest.as_ref(),
            rec.next_inode_lo,
            rec.next_inode_hi,
            store,
        ) {
            Ok(e) => e,
            Err(e) => {
                report.issues.push(FsckIssue::ReplayFailed {
                    shard_id,
                    err: e.to_string(),
                });
                continue;
            }
        };
        report.shards_checked += 1;

        for (&inode_id, node) in &engine.inodes {
            report.inodes_checked += 1;
            if let Some(&prev_shard) = seen_inodes.get(&inode_id) {
                report.issues.push(FsckIssue::DuplicateInode {
                    inode: inode_id,
                    shards: (prev_shard, shard_id),
                });
            } else {
                seen_inodes.insert(inode_id, shard_id);
            }
            if node.kind == InodeKind::File {
                for ext in &node.extents {
                    referenced_data
                        .entry(ext.pool_id)
                        .or_default()
                        .insert(ext.chunk_id);
                    let Some(need) = ext.chunk_offset.checked_add(ext.len) else {
                        report.issues.push(FsckIssue::ExtentOverflow {
                            shard_id,
                            inode: inode_id,
                            pool_id: ext.pool_id,
                            chunk_id: ext.chunk_id,
                            offset: ext.chunk_offset,
                            len: ext.len,
                        });
                        continue;
                    };
                    if need == 0 {
                        continue;
                    }
                    let prot = fs_prot_to_cnode(&ext.protection);
                    match store.chunk_len_protected(ext.pool_id, ext.chunk_id, &prot) {
                        Ok(have) if have < need => {
                            report.issues.push(FsckIssue::TruncatedExtentChunk {
                                shard_id,
                                inode: inode_id,
                                pool_id: ext.pool_id,
                                chunk_id: ext.chunk_id,
                                need,
                                have,
                            });
                        }
                        Ok(_) => {}
                        Err(_) => {
                            report.issues.push(FsckIssue::MissingExtentChunk {
                                shard_id,
                                inode: inode_id,
                                pool_id: ext.pool_id,
                                chunk_id: ext.chunk_id,
                            });
                        }
                    }
                }
            }
        }

        for entry in engine.dir_entries.values() {
            if let DirEntry::Delegation {
                child_shard,
                child_root_inode,
            } = entry
            {
                match shards.get(child_shard) {
                    None => report.issues.push(FsckIssue::BrokenDelegation {
                        parent_shard: shard_id,
                        child_shard: *child_shard,
                        reason: "child shard missing".into(),
                    }),
                    Some(c) if c.state == ShardState::Dissolved => {
                        report.issues.push(FsckIssue::BrokenDelegation {
                            parent_shard: shard_id,
                            child_shard: *child_shard,
                            reason: "child shard is dissolved".into(),
                        });
                    }
                    Some(c) if c.parent_shard != Some(shard_id) => {
                        report.issues.push(FsckIssue::BrokenDelegation {
                            parent_shard: shard_id,
                            child_shard: *child_shard,
                            reason: format!("parent mismatch: {:?}", c.parent_shard),
                        });
                    }
                    Some(c) if c.root_inode != *child_root_inode => {
                        report.issues.push(FsckIssue::BrokenDelegation {
                            parent_shard: shard_id,
                            child_shard: *child_shard,
                            reason: "root inode mismatch".into(),
                        });
                    }
                    Some(_) => {}
                }
            }
        }
    }

    for (pool_id, live) in referenced_meta {
        let live_data = referenced_data.get(&pool_id);
        match store.list_chunks(pool_id) {
            Ok(existing) => {
                for cid in existing {
                    if !live.contains(&cid) && !live_data.is_some_and(|d| d.contains(&cid)) {
                        report.issues.push(FsckIssue::LeakedMetaChunk {
                            pool_id,
                            chunk_id: cid,
                        });
                    }
                }
            }
            Err(e) => {
                report.issues.push(FsckIssue::ReplayFailed {
                    shard_id: 0,
                    err: format!("failed listing meta pool {pool_id}: {e}"),
                });
            }
        }
    }

    let mut data_pools: BTreeSet<PoolId> = BTreeSet::new();
    for &pid in map.pools.keys() {
        if !meta_pools.contains(&pid) {
            data_pools.insert(pid);
        }
    }
    for &pid in referenced_data.keys() {
        if !meta_pools.contains(&pid) {
            data_pools.insert(pid);
        }
    }
    for pool_id in data_pools {
        let live = referenced_data.get(&pool_id);
        match store.list_chunks(pool_id) {
            Ok(existing) => {
                for cid in existing {
                    if !live.is_some_and(|s| s.contains(&cid)) {
                        report.issues.push(FsckIssue::LeakedDataChunk {
                            pool_id,
                            chunk_id: cid,
                        });
                    }
                }
            }
            Err(e) => {
                report.issues.push(FsckIssue::ReplayFailed {
                    shard_id: 0,
                    err: format!("failed listing data pool {pool_id}: {e}"),
                });
            }
        }
    }

    report
}

/// Safely delete every orphan/leaked data chunk reported in `report`.
///
/// Fails closed without deleting any chunk if `report` contains any shard-table,
/// replay, manifest, delegation, duplicate-inode, or SST integrity error.
/// Ignores `StoreError::NotFound` so repeated repairs are idempotent.
/// Returns the number of chunks actually deleted.
pub fn gc_orphan_chunks(store: &dyn ShardStore, report: &FsckReport) -> Result<usize, FsError> {
    for issue in &report.issues {
        match issue {
            FsckIssue::MissingRootShard
            | FsckIssue::ReplayFailed { .. }
            | FsckIssue::InvalidLsmManifest { .. }
            | FsckIssue::DuplicateInode { .. }
            | FsckIssue::BrokenDelegation { .. }
            | FsckIssue::MissingSstChunk { .. }
            | FsckIssue::TruncatedSstChunk { .. } => {
                return Err(FsError::InvalidState(format!(
                    "refusing to GC orphan chunks with unsafe fsck issue: {issue:?}"
                )));
            }
            FsckIssue::MissingExtentChunk { .. }
            | FsckIssue::TruncatedExtentChunk { .. }
            | FsckIssue::ExtentOverflow { .. }
            | FsckIssue::LeakedMetaChunk { .. }
            | FsckIssue::LeakedDataChunk { .. } => {}
        }
    }

    let mut deleted = 0usize;
    for issue in &report.issues {
        if let FsckIssue::LeakedDataChunk { pool_id, chunk_id } = *issue {
            match store.delete_chunk(pool_id, chunk_id) {
                Ok(()) => deleted += 1,
                Err(StoreError::NotFound { .. }) => {}
                Err(e) => return Err(FsError::Store(e)),
            }
        }
    }
    Ok(deleted)
}

#[cfg(test)]
#[path = "fsck_tests.rs"]
mod tests;
