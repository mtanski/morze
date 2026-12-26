//! Cluster consistency checker and age-guarded orphan chunk reaper for `morzedb`.

use std::collections::{BTreeMap, BTreeSet};

use morze_lsm::LsmManifest;
use morzedb_mdnode::{ClusterMetaStore, ShardRecord, ShardZero};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Consistency issue discovered while auditing a `morzedb` cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum FsckIssue {
    /// `metadb/root_meta_shard` pointer is absent in `ClusterMetaStore`.
    MissingRootMetaPointer,
    /// `metadb/root_meta_shard` pointer or referenced `Shard 0` snapshot is invalid.
    CorruptRootMeta { err: String },
    /// Two active shards in the same table group have overlapping key ranges.
    OverlappingShards {
        group_id: u64,
        shard_a: u64,
        shard_b: u64,
    },
    /// Consecutive active shards in the same table group leave an uncovered key gap.
    GapBetweenShards {
        group_id: u64,
        expected_low: Vec<u8>,
        actual_low: Vec<u8>,
    },
    /// A shard points to a manifest chunk that does not exist in `ClusterMetaStore`.
    MissingManifestChunk { shard_id: u64, chunk_id: u128 },
    /// A shard manifest chunk could not be fetched or failed wire/CRC32 validation.
    CorruptManifestChunk {
        shard_id: u64,
        chunk_id: u128,
        err: String,
    },
    /// An SSTable referenced by a live manifest does not exist in `ClusterMetaStore`.
    MissingSstChunk {
        shard_id: u64,
        sst_id: u64,
        chunk_id: u128,
    },
    /// An SSTable referenced by a live manifest could not be read due to a store error.
    SstReadError {
        shard_id: u64,
        sst_id: u64,
        chunk_id: u128,
        err: String,
    },
    /// Recorded `sys_shared_sst_refs` count differs from active manifest references.
    SharedRefCountMismatch {
        chunk_id: u128,
        recorded: u64,
        actual: u64,
    },
    /// A `sys_shared_sst_refs` entry contains a negative reference count.
    NegativeRefCount { chunk_id: u128, value: i64 },
    /// An outbox consumer watermark exceeded the source shard's max committed sequence.
    WatermarkRegression {
        source_shard_id: u64,
        watermark: u64,
        max_committed_seq: u64,
    },
    /// A chunk exists in storage inventory without any live metadata reference.
    OrphanChunk { chunk_id: u128, age_secs: u64 },
}

/// Summary returned by [`audit_cluster`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct FsckReport {
    /// All consistency issues found during the audit.
    pub issues: Vec<FsckIssue>,
    /// Number of active user shards audited.
    pub checked_shards: usize,
    /// Number of SSTable entries verified across decoded manifests.
    pub checked_ssts: usize,
    /// Number of orphan chunks deleted by GC.
    pub reaped_orphans: usize,
}

impl FsckReport {
    /// Returns `true` when no issues were reported.
    pub fn is_clean(&self) -> bool {
        self.issues.is_empty()
    }
}

/// Inventory abstraction over chunks stored in object/snode storage for orphan checks and GC.
pub trait ChunkInventory {
    /// Return `(chunk_id, age_secs)` for all chunks currently visible in storage.
    fn list_chunks_with_age(&self) -> Vec<(u128, u64)>;

    /// Delete the specified chunk from storage.
    fn delete_chunk(&self, chunk_id: u128) -> Result<(), String>;
}

/// Inspect `Shard 0` JSON snapshot bytes for `sys_shared_sst_refs` and `log_manifests` references.
fn parse_root_snapshot(
    data: &[u8],
    referenced_chunks: &mut BTreeSet<u128>,
    snapshot_shared_refs: &mut BTreeSet<u128>,
    negative_shared_refs: &mut BTreeSet<u128>,
    issues: &mut Vec<FsckIssue>,
) -> Result<(), String> {
    let val: Value =
        serde_json::from_slice(data).map_err(|e| format!("decode shard 0 snapshot: {e}"))?;
    let obj = val
        .as_object()
        .ok_or_else(|| "shard 0 snapshot root is not a JSON object".to_string())?;

    if let Some(refs_val) = obj.get("sys_shared_sst_refs") {
        let refs_map = refs_val
            .as_object()
            .ok_or_else(|| "sys_shared_sst_refs is not a JSON object".to_string())?;
        for (k, entry) in refs_map {
            let chunk_id = k
                .parse::<u128>()
                .map_err(|e| format!("invalid sys_shared_sst_refs key '{k}': {e}"))?;
            let rc_val = entry
                .get("ref_count")
                .ok_or_else(|| format!("missing ref_count for shared chunk {chunk_id}"))?;
            if let Some(signed) = rc_val.as_i64() {
                if signed < 0 {
                    negative_shared_refs.insert(chunk_id);
                    issues.push(FsckIssue::NegativeRefCount {
                        chunk_id,
                        value: signed,
                    });
                } else if signed > 0 {
                    snapshot_shared_refs.insert(chunk_id);
                    referenced_chunks.insert(chunk_id);
                }
            } else if let Some(unsigned) = rc_val.as_u64() {
                if unsigned > 0 {
                    snapshot_shared_refs.insert(chunk_id);
                    referenced_chunks.insert(chunk_id);
                }
            } else {
                return Err(format!("invalid ref_count for shared chunk {chunk_id}"));
            }
        }
    }

    if let Some(lm_val) = obj.get("log_manifests") {
        let lm_map = lm_val
            .as_object()
            .ok_or_else(|| "log_manifests is not a JSON object".to_string())?;
        for entry in lm_map.values() {
            if let Some(cid) = parse_u128_field(entry.get("chunk_id")) {
                if cid != 0 {
                    referenced_chunks.insert(cid);
                }
            }
        }
    }

    Ok(())
}

fn parse_u128_field(val: Option<&Value>) -> Option<u128> {
    let v = val?;
    if let Some(u) = v.as_u64() {
        return Some(u as u128);
    }
    if let Some(s) = v.as_str() {
        return s.parse::<u128>().ok();
    }
    serde_json::from_value::<u128>(v.clone()).ok()
}

/// Audit cluster metadata, shard coverage, manifests, SST chunks, shared refcounts,
/// outbox watermarks, and optional orphan chunks.
pub fn audit_cluster(
    store: &dyn ClusterMetaStore,
    shard_zero: &ShardZero,
    outbox_watermarks: &[(u64, u64, u64)],
    inventory: Option<&dyn ChunkInventory>,
    gc_orphans: bool,
    min_age_secs: u64,
) -> FsckReport {
    let mut report = FsckReport::default();
    let mut referenced_chunks: BTreeSet<u128> = BTreeSet::new();
    let mut snapshot_shared_refs: BTreeSet<u128> = BTreeSet::new();
    let mut negative_shared_refs: BTreeSet<u128> = BTreeSet::new();
    let mut metadata_incomplete = false;

    // 1. Validate Shard 0 root metadata pointer and snapshot chunk.
    match store.get_root_meta_pointer() {
        Err(err) => {
            metadata_incomplete = true;
            report.issues.push(FsckIssue::CorruptRootMeta { err });
        }
        Ok(None) => {
            metadata_incomplete = true;
            report.issues.push(FsckIssue::MissingRootMetaPointer);
        }
        Ok(Some(ptr_bytes)) => {
            if ptr_bytes.len() < 16 {
                metadata_incomplete = true;
                report.issues.push(FsckIssue::CorruptRootMeta {
                    err: format!("root meta pointer too short: {} bytes", ptr_bytes.len()),
                });
            } else {
                let mut id_bytes = [0u8; 16];
                id_bytes.copy_from_slice(&ptr_bytes[..16]);
                let root_chunk_id = u128::from_le_bytes(id_bytes);
                match store.get_chunk(root_chunk_id) {
                    Err(err) => {
                        metadata_incomplete = true;
                        report.issues.push(FsckIssue::CorruptRootMeta { err });
                    }
                    Ok(None) => {
                        metadata_incomplete = true;
                        report.issues.push(FsckIssue::CorruptRootMeta {
                            err: format!("root meta snapshot chunk {root_chunk_id:#x} not found"),
                        });
                    }
                    Ok(Some(data)) => {
                        match parse_root_snapshot(
                            &data,
                            &mut referenced_chunks,
                            &mut snapshot_shared_refs,
                            &mut negative_shared_refs,
                            &mut report.issues,
                        ) {
                            Ok(()) => {
                                referenced_chunks.insert(root_chunk_id);
                            }
                            Err(err) => {
                                metadata_incomplete = true;
                                report.issues.push(FsckIssue::CorruptRootMeta { err });
                            }
                        }
                    }
                }
            }
        }
    }

    // 2. Gather active user shards (protecting Shard 0 and draining shard chunks from GC).
    let log_store = shard_zero.log_manifest_store();
    let mut by_group: BTreeMap<u64, Vec<ShardRecord>> = BTreeMap::new();
    let mut active_shards: Vec<ShardRecord> = Vec::new();
    for shard_id in shard_zero.all_shard_ids() {
        let Some(rec) = shard_zero.get_shard(shard_id) else {
            continue;
        };
        if shard_id == 0 || rec.state == "draining" {
            if rec.log_manifest_chunk_id != 0 {
                referenced_chunks.insert(rec.log_manifest_chunk_id);
            }
            if let Some(lm_ptr) = log_store.get(shard_id) {
                if lm_ptr.chunk_id != 0 {
                    referenced_chunks.insert(lm_ptr.chunk_id);
                }
            }
            if rec.manifest_chunk_id != 0 {
                referenced_chunks.insert(rec.manifest_chunk_id);
                match store.get_chunk(rec.manifest_chunk_id) {
                    Ok(Some(bytes)) => match LsmManifest::decode(&bytes) {
                        Ok(manifest) => {
                            for sst in manifest.iter_all_ssts() {
                                referenced_chunks.insert(sst.chunk_id_128());
                            }
                        }
                        Err(err) => {
                            metadata_incomplete = true;
                            report.issues.push(FsckIssue::CorruptManifestChunk {
                                shard_id: rec.shard_id,
                                chunk_id: rec.manifest_chunk_id,
                                err: err.to_string(),
                            });
                        }
                    },
                    Ok(None) => {
                        metadata_incomplete = true;
                        report.issues.push(FsckIssue::MissingManifestChunk {
                            shard_id: rec.shard_id,
                            chunk_id: rec.manifest_chunk_id,
                        });
                    }
                    Err(err) => {
                        metadata_incomplete = true;
                        report.issues.push(FsckIssue::CorruptManifestChunk {
                            shard_id: rec.shard_id,
                            chunk_id: rec.manifest_chunk_id,
                            err,
                        });
                    }
                }
            }
            continue;
        }
        if rec.state == "split" {
            continue;
        }
        if rec.log_manifest_chunk_id != 0 {
            referenced_chunks.insert(rec.log_manifest_chunk_id);
        }
        if let Some(lm_ptr) = log_store.get(shard_id) {
            if lm_ptr.chunk_id != 0 {
                referenced_chunks.insert(lm_ptr.chunk_id);
            }
        }
        by_group
            .entry(rec.group_id)
            .or_default()
            .push(rec.clone());
        active_shards.push(rec);
    }
    report.checked_shards = active_shards.len();

    // 3. Check contiguous non-overlapping [low_key, high_key) coverage per group_id.
    for (group_id, mut shards) in by_group {
        shards.sort_by(|a, b| a.low_key.cmp(&b.low_key).then(a.shard_id.cmp(&b.shard_id)));
        for pair in shards.windows(2) {
            let prev = &pair[0];
            let curr = &pair[1];
            if prev.high_key.is_empty() || curr.low_key < prev.high_key {
                report.issues.push(FsckIssue::OverlappingShards {
                    group_id,
                    shard_a: prev.shard_id,
                    shard_b: curr.shard_id,
                });
            } else if curr.low_key > prev.high_key {
                report.issues.push(FsckIssue::GapBetweenShards {
                    group_id,
                    expected_low: prev.high_key.clone(),
                    actual_low: curr.low_key.clone(),
                });
            }
        }
    }

    // 4. Decode every live LsmManifest chunk and check referenced SST chunks.
    let mut actual_shared_counts: BTreeMap<u128, u64> = BTreeMap::new();
    for rec in &active_shards {
        if rec.manifest_chunk_id == 0 {
            continue;
        }
        referenced_chunks.insert(rec.manifest_chunk_id);
        let bytes = match store.get_chunk(rec.manifest_chunk_id) {
            Err(err) => {
                metadata_incomplete = true;
                report.issues.push(FsckIssue::CorruptManifestChunk {
                    shard_id: rec.shard_id,
                    chunk_id: rec.manifest_chunk_id,
                    err,
                });
                continue;
            }
            Ok(None) => {
                metadata_incomplete = true;
                report.issues.push(FsckIssue::MissingManifestChunk {
                    shard_id: rec.shard_id,
                    chunk_id: rec.manifest_chunk_id,
                });
                continue;
            }
            Ok(Some(b)) => b,
        };

        let manifest = match LsmManifest::decode(&bytes) {
            Ok(m) => m,
            Err(err) => {
                metadata_incomplete = true;
                report.issues.push(FsckIssue::CorruptManifestChunk {
                    shard_id: rec.shard_id,
                    chunk_id: rec.manifest_chunk_id,
                    err: err.to_string(),
                });
                continue;
            }
        };

        let mut seen_shared_in_shard: BTreeSet<u128> = BTreeSet::new();
        for sst in manifest.iter_all_ssts() {
            report.checked_ssts += 1;
            let cid = sst.chunk_id_128();
            referenced_chunks.insert(cid);
            match store.get_chunk(cid) {
                Ok(Some(_)) => {}
                Ok(None) => {
                    report.issues.push(FsckIssue::MissingSstChunk {
                        shard_id: rec.shard_id,
                        sst_id: sst.sst_id,
                        chunk_id: cid,
                    });
                }
                Err(err) => {
                    report.issues.push(FsckIssue::SstReadError {
                        shard_id: rec.shard_id,
                        sst_id: sst.sst_id,
                        chunk_id: cid,
                        err,
                    });
                }
            }
            if sst.shared {
                seen_shared_in_shard.insert(cid);
            }
        }

        for cid in seen_shared_in_shard {
            *actual_shared_counts.entry(cid).or_insert(0) += 1;
        }
    }

    // 5. Compare actual active manifest shared references against sys_shared_sst_refs.
    let mut all_shared_ids: BTreeSet<u128> = actual_shared_counts.keys().copied().collect();
    all_shared_ids.extend(snapshot_shared_refs.iter().copied());
    for cid in all_shared_ids {
        if negative_shared_refs.contains(&cid) {
            continue;
        }
        let recorded = shard_zero.shared_ref_count(cid);
        let actual = actual_shared_counts.get(&cid).copied().unwrap_or(0);
        if recorded != actual {
            report.issues.push(FsckIssue::SharedRefCountMismatch {
                chunk_id: cid,
                recorded,
                actual,
            });
        }
    }

    // 6. Verify outbox watermark records do not exceed max_committed_seq.
    for &(source_shard_id, watermark, max_committed_seq) in outbox_watermarks {
        if watermark > max_committed_seq {
            report.issues.push(FsckIssue::WatermarkRegression {
                source_shard_id,
                watermark,
                max_committed_seq,
            });
        }
    }

    // 7. Scan storage inventory for unreferenced orphans and optionally reap old ones.
    // Never delete chunks if root metadata or any shard manifest failed to load/decode.
    if let Some(inv) = inventory {
        for (chunk_id, age_secs) in inv.list_chunks_with_age() {
            if !referenced_chunks.contains(&chunk_id) {
                report.issues.push(FsckIssue::OrphanChunk { chunk_id, age_secs });
                if gc_orphans
                    && !metadata_incomplete
                    && age_secs >= min_age_secs
                    && inv.delete_chunk(chunk_id).is_ok()
                {
                    report.reaped_orphans += 1;
                }
            }
        }
    }

    report
}
