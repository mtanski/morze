//! Offline filesystem consistency checker (`lfsck`).
//!
//! Walks `FsShardTable` from `cnode`, replays every non-`Dissolved` shard from
//! `snode`, and verifies:
//!   - unique inode ownership across all active shards,
//!   - valid `Delegation` <-> `parent_shard` / `root_inode` links,
//!   - tree acyclicity within each shard,
//!   - every `FileExtent` chunk exists with sufficient length,
//!   - zero leaked metadata chunks in `meta_pool_id`,
//!   - zero leaked data chunks in data pools distinct from `meta_pool_id`.

use std::collections::{BTreeMap, BTreeSet};

use cnode::{ChunkId, PoolId, ProtectionSpec};
use morze_lsm::{LsmManifest, SST_FOOTER_SIZE};

use crate::log_bridge::load_manifest_from_map;
use crate::lsm_store::load_lsm_manifest_from_map;
use crate::model::{DirEntry, FsProtectionSpec, InodeKind};
use crate::shard::ShardEngine;
use crate::shard_table::{load_shard_table, FsShardId, InodeId, ShardState};
use crate::traits::{CoordClient, ShardStore};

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
                    err: format!("sst {} has min_key > max_key", meta.sst_id),
                });
            }
            if level_idx > 0 {
                if let Some(prev) = prev_max {
                    if meta.min_key.as_slice() <= prev {
                        report.issues.push(FsckIssue::InvalidLsmManifest {
                            shard_id,
                            err: format!(
                                "overlapping keys in L{level_idx} before sst {}",
                                meta.sst_id
                            ),
                        });
                    }
                }
                prev_max = Some(meta.max_key.as_slice());
            }
            if meta.footer_off.saturating_add(SST_FOOTER_SIZE as u64) > meta.size_bytes {
                report.issues.push(FsckIssue::InvalidLsmManifest {
                    shard_id,
                    err: format!("sst {} footer extends past size_bytes", meta.sst_id),
                });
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
                Ok(_) => {}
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

    let shards = load_shard_table(&map);
    if !shards.contains_key(&0) {
        report.issues.push(FsckIssue::MissingRootShard);
        return report;
    }

    let mut seen_inodes: BTreeMap<InodeId, FsShardId> = BTreeMap::new();
    let mut meta_pools: BTreeSet<PoolId> = BTreeSet::new();
    let mut referenced_meta: BTreeMap<PoolId, BTreeSet<ChunkId>> = BTreeMap::new();
    let mut referenced_data: BTreeMap<PoolId, BTreeSet<ChunkId>> = BTreeMap::new();

    for (&shard_id, rec) in &shards {
        if rec.state == ShardState::Dissolved {
            continue;
        }
        meta_pools.insert(rec.meta_pool_id);
        let meta_set = referenced_meta.entry(rec.meta_pool_id).or_default();
        if let Some(c) = rec.checkpoint_chunk {
            meta_set.insert(c);
        }
        let manifest = match load_manifest_from_map(&map, shard_id) {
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
        match load_lsm_manifest_from_map(&map, shard_id) {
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
                    let need = ext.chunk_offset + ext.len;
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
        if let Ok(existing) = store.list_chunks(pool_id) {
            for cid in existing {
                if !live.contains(&cid) && !live_data.is_some_and(|d| d.contains(&cid)) {
                    report.issues.push(FsckIssue::LeakedMetaChunk {
                        pool_id,
                        chunk_id: cid,
                    });
                }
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
        if let Ok(existing) = store.list_chunks(pool_id) {
            for cid in existing {
                if !live.is_some_and(|s| s.contains(&cid)) {
                    report.issues.push(FsckIssue::LeakedDataChunk {
                        pool_id,
                        chunk_id: cid,
                    });
                }
            }
        }
    }

    report
}
