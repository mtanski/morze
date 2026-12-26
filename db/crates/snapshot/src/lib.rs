//! Zero-copy immutable snapshot capture, parallel split planning, and direct-to-`snode`
//! streaming reads for `morzedb`.

use std::collections::BTreeSet;

use morze_lsm::{CursorStep, LsmConfig, LsmEngine, LsmError, LsmManifest, SstMeta};
use morzedb_mdnode::{ClusterMetaStore, ShardZero, TempPinTable, MAX_TEMP_PIN_ENTRIES};
use thiserror::Error;

/// Maximum consecutive metadata/block reload requests allowed for a single cursor step
/// before aborting to guard against corrupt SST metadata loops.
const MAX_RELOAD_STEPS: usize = 65_536;

/// Errors returned by snapshot capture, split planning, and direct SST reading.
#[derive(Debug, Error)]
pub enum SnapshotError {
    /// Underlying `ClusterMetaStore` operation failed.
    #[error("store error: {0}")]
    Store(String),
    /// A shard manifest chunk referenced by `ShardZero` was missing from the store.
    #[error("missing manifest chunk {chunk_id:#x} for shard {shard_id}")]
    MissingManifestChunk { shard_id: u64, chunk_id: u128 },
    /// A shard manifest chunk failed wire or CRC32 validation.
    #[error("corrupt manifest chunk {chunk_id:#x} for shard {shard_id}: {err}")]
    CorruptManifestChunk {
        shard_id: u64,
        chunk_id: u128,
        err: String,
    },
    /// Pinning snapshot chunks in [`TempPinTable`] failed (e.g. table full of live pins).
    #[error("pin failed: {0}")]
    PinFailed(String),
    /// Target SSTable was not found in the referenced snapshot shard manifest.
    #[error("sst {sst_id} (cf {cf_id}) not found in shard {shard_id} snapshot")]
    MissingSst {
        shard_id: u64,
        cf_id: u32,
        sst_id: u64,
    },
    /// An [`LsmEngine`] / [`LsmCursor`](morze_lsm::LsmCursor) operation failed.
    #[error("lsm error: {0}")]
    Lsm(String),
    /// Cursor exceeded the reload safety cap while reading an SST chunk.
    #[error("exceeded max reload steps ({MAX_RELOAD_STEPS}) reading chunk {chunk_id:#x}")]
    TooManyReloads { chunk_id: u128 },
}

impl From<LsmError> for SnapshotError {
    fn from(err: LsmError) -> Self {
        Self::Lsm(err.to_string())
    }
}

/// Frozen metadata view of a single active shard captured at snapshot time.
#[derive(Debug, Clone)]
pub struct SnapshotShard {
    pub shard_id: u64,
    pub group_id: u64,
    pub low_key: Vec<u8>,
    pub high_key: Vec<u8>,
    pub manifest_chunk_id: u128,
    pub manifest: LsmManifest,
    pub snode_hint: String,
}

/// Handle representing a pinned, immutable multi-shard snapshot of a table group.
///
/// Every manifest chunk and referenced SST chunk is pinned in [`TempPinTable`] at capture
/// time so compaction and orphan GC cannot delete them until [`Self::release`] is called
/// (or the pin TTL expires).
#[derive(Debug)]
pub struct SnapshotHandle {
    pub group_id: u64,
    pub shards: Vec<SnapshotShard>,
    pub pinned_chunks: Vec<u128>,
    pub captured_at_ms: u64,
    pub expires_at_ms: u64,
}

impl SnapshotHandle {
    /// Capture an immutable snapshot of all active shards belonging to `group_id`.
    ///
    /// Pins every shard's manifest chunk and every SST chunk referenced by that manifest
    /// in `pin_table`. If `pin_table` does not have enough capacity for all newly pinned
    /// chunks (after reaping expired pins), returns [`SnapshotError::PinFailed`] without
    /// evicting or silently unpinning any live pin.
    pub fn capture(
        group_id: u64,
        shard_zero: &ShardZero,
        store: &dyn ClusterMetaStore,
        pin_table: &mut TempPinTable,
        now_ms: u64,
        ttl_ms: u64,
    ) -> Result<Self, SnapshotError> {
        let mut shards = Vec::new();
        let mut unique_chunks = BTreeSet::new();

        for shard_id in shard_zero.all_shard_ids() {
            if shard_id == 0 {
                continue;
            }
            let Some(rec) = shard_zero.get_shard(shard_id) else {
                continue;
            };
            if rec.group_id != group_id || rec.state != "active" {
                continue;
            }
            let manifest = if rec.manifest_chunk_id == 0 {
                LsmManifest::new(LsmConfig::default().num_levels)
            } else {
                let bytes = store
                    .get_chunk(rec.manifest_chunk_id)
                    .map_err(SnapshotError::Store)?
                    .ok_or(SnapshotError::MissingManifestChunk {
                        shard_id: rec.shard_id,
                        chunk_id: rec.manifest_chunk_id,
                    })?;
                let decoded = LsmManifest::decode(&bytes).map_err(|e| {
                    SnapshotError::CorruptManifestChunk {
                        shard_id: rec.shard_id,
                        chunk_id: rec.manifest_chunk_id,
                        err: e.to_string(),
                    }
                })?;
                unique_chunks.insert(rec.manifest_chunk_id);
                for sst in decoded.iter_all_ssts() {
                    unique_chunks.insert(sst.chunk_id_128());
                }
                decoded
            };
            shards.push(SnapshotShard {
                shard_id: rec.shard_id,
                group_id: rec.group_id,
                low_key: rec.low_key,
                high_key: rec.high_key,
                manifest_chunk_id: rec.manifest_chunk_id,
                manifest,
                snode_hint: rec.owner_addr,
            });
        }

        shards.sort_by(|a, b| a.low_key.cmp(&b.low_key).then(a.shard_id.cmp(&b.shard_id)));

        // Reap expired pins first, then check capacity atomically before inserting any new pin.
        pin_table.reap_expired(now_ms);
        let new_pins_needed = unique_chunks
            .iter()
            .filter(|cid| !pin_table.is_pinned(&cid.to_le_bytes(), now_ms))
            .count();
        if pin_table.len().saturating_add(new_pins_needed) > MAX_TEMP_PIN_ENTRIES {
            return Err(SnapshotError::PinFailed(format!(
                "temp pin table full of active pins (live={}, needed={}, max={MAX_TEMP_PIN_ENTRIES})",
                pin_table.len(),
                new_pins_needed
            )));
        }

        let mut pinned_chunks = Vec::with_capacity(unique_chunks.len());
        let mut expires_at_ms = now_ms;
        for cid in unique_chunks {
            match pin_table.pin(cid.to_le_bytes().to_vec(), ttl_ms, now_ms) {
                Ok(exp) => {
                    if exp > expires_at_ms {
                        expires_at_ms = exp;
                    }
                    pinned_chunks.push(cid);
                }
                Err(e) => {
                    for prev_cid in &pinned_chunks {
                        pin_table.unpin(&prev_cid.to_le_bytes());
                    }
                    return Err(SnapshotError::PinFailed(e));
                }
            }
        }

        Ok(Self {
            group_id,
            shards,
            pinned_chunks,
            captured_at_ms: now_ms,
            expires_at_ms,
        })
    }

    /// Release all chunk pins held by this snapshot handle.
    ///
    /// Drains `self.pinned_chunks` so repeated calls are strictly idempotent
    /// and can never decrement a live concurrent snapshot's refcount.
    pub fn release(&mut self, pin_table: &mut TempPinTable) -> usize {
        let mut removed = 0usize;
        for cid in self.pinned_chunks.drain(..) {
            if pin_table.unpin(&cid.to_le_bytes()) {
                removed += 1;
            }
        }
        removed
    }

    /// Look up a captured shard by `shard_id`.
    pub fn shard(&self, shard_id: u64) -> Option<&SnapshotShard> {
        self.shards.iter().find(|s| s.shard_id == shard_id)
    }
}

/// Parallel work unit referencing a single immutable SST chunk within a snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputSplit {
    pub shard_id: u64,
    pub cf_id: u32,
    pub sst_id: u64,
    pub chunk_id: u128,
    pub min_key: Vec<u8>,
    pub max_key: Vec<u8>,
    pub estimated_bytes: u64,
    pub snode_hint: String,
}

/// Plan parallel SST-level input splits for `cf_id` across all shards in `snapshot`.
///
/// Emits splits ordered deterministically by shard key range, level, and effective key range,
/// skipping SSTs whose clamped `[clamp_low, clamp_high)` range is empty.
pub fn plan_splits(
    snapshot: &SnapshotHandle,
    cf_id: u32,
    target_split_bytes: u64,
) -> Vec<InputSplit> {
    let mut splits = Vec::new();
    let _ = target_split_bytes;

    for shard in &snapshot.shards {
        let Some(levels) = shard.manifest.cf_levels(cf_id) else {
            continue;
        };
        for level in levels {
            for sst in level {
                if sst.is_empty_effective_range() {
                    continue;
                }
                splits.push(InputSplit {
                    shard_id: shard.shard_id,
                    cf_id,
                    sst_id: sst.sst_id,
                    chunk_id: sst.chunk_id_128(),
                    min_key: sst.effective_min().to_vec(),
                    max_key: sst.effective_max().0.to_vec(),
                    estimated_bytes: sst.size_bytes,
                    snode_hint: shard.snode_hint.clone(),
                });
            }
        }
    }

    splits
}

/// Streaming direct-to-`snode` reader over a single immutable snapshot SST split.
///
/// Uses [`ClusterMetaStore::get_range`] to satisfy [`LsmCursor`](morze_lsm::LsmCursor)
/// `NeedMeta`/`NeedBlock` steps directly from immutable SST chunks without routing
/// any traffic through live `mdnode`s. Strictly enforces the SST's `[clamp_low, clamp_high)`
/// bounds.
pub struct SplitReader {
    engine: LsmEngine,
    cf_id: u32,
    chunk_id: u128,
    last_key: Option<Vec<u8>>,
    finished: bool,
}

impl SplitReader {
    /// Open a streaming reader for `split` using the immutable SST metadata captured in `shard`.
    pub fn open(shard: &SnapshotShard, split: &InputSplit) -> Result<Self, SnapshotError> {
        let sst = find_sst_in_cf(&shard.manifest, split.cf_id, split.sst_id)
            .ok_or(SnapshotError::MissingSst {
                shard_id: shard.shard_id,
                cf_id: split.cf_id,
                sst_id: split.sst_id,
            })?
            .clone();
        Ok(Self::from_sst(split.cf_id, sst))
    }

    /// Construct a streaming reader mounting all SSTs of `cf_id` from `shard`'s
    /// immutable manifest into a single [`LsmEngine`], so L0 newest-first
    /// overwrites and tombstones reconcile accurately without resurrecting deleted keys.
    pub fn from_shard(
        shard: &SnapshotShard,
        cf_id: u32,
        _store: &dyn ClusterMetaStore,
    ) -> Self {
        let cfg = LsmConfig::default();
        let src_levels = shard.manifest.cf_levels(cf_id);
        let num_levels = src_levels
            .map(|levels| cfg.num_levels.max(levels.len()))
            .unwrap_or(cfg.num_levels);
        let mut manifest = LsmManifest::new(num_levels);
        let mut first_chunk_id = 0u128;
        if let Some(levels) = src_levels {
            let dst_levels = manifest.cf_levels_mut(cf_id, num_levels);
            for (lvl_idx, level) in levels.iter().enumerate() {
                for sst in level {
                    if sst.is_empty_effective_range() {
                        continue;
                    }
                    if first_chunk_id == 0 {
                        first_chunk_id = sst.chunk_id_128();
                    }
                    dst_levels[lvl_idx].push(sst.clone());
                }
            }
        }
        let engine = LsmEngine::open(cfg, manifest);
        Self {
            engine,
            cf_id,
            chunk_id: first_chunk_id,
            last_key: None,
            finished: false,
        }
    }

    /// Low-level single-SST reader constructed directly from an [`SstMeta`]
    /// (including its clamp bounds).
    ///
    /// Note: this does NOT reconcile overwrites or tombstones across multiple SSTs;
    /// prefer [`Self::from_shard`] for consistent shard-level snapshot reads.
    pub fn from_sst(cf_id: u32, sst: SstMeta) -> Self {
        let cfg = LsmConfig::default();
        let num_levels = cfg.num_levels.max(sst.level as usize + 1);
        let mut manifest = LsmManifest::new(num_levels);
        let chunk_id = sst.chunk_id_128();
        let lvl = sst.level as usize;
        manifest.cf_levels_mut(cf_id, num_levels)[lvl].push(sst);
        let engine = LsmEngine::open(cfg, manifest);
        Self {
            engine,
            cf_id,
            chunk_id,
            last_key: None,
            finished: false,
        }
    }

    /// Fetch the next live `(key, value)` entry strictly within the SST's
    /// `[clamp_low, clamp_high)` range, reading byte ranges directly from `store`.
    pub fn next_kv(
        &mut self,
        store: &dyn ClusterMetaStore,
    ) -> Result<Option<(Vec<u8>, Vec<u8>)>, SnapshotError> {
        if self.finished {
            return Ok(None);
        }

        for _ in 0..MAX_RELOAD_STEPS {
            let step = {
                let mut cursor = self.engine.cursor_cf(self.cf_id);
                match self.last_key.as_deref() {
                    None => cursor.first()?,
                    Some(prev) => match cursor.seek_ge(prev)? {
                        CursorStep::Ready(Some((k, _))) if k.as_slice() == prev => cursor.next()?,
                        other => other,
                    },
                }
            };

            match step {
                CursorStep::Ready(Some((k, v))) => {
                    self.last_key = Some(k.clone());
                    return Ok(Some((k, v)));
                }
                CursorStep::Ready(None) => {
                    self.finished = true;
                    return Ok(None);
                }
                CursorStep::NeedMeta {
                    sst_id,
                    chunk_id,
                    offset,
                    len,
                } => {
                    let bytes = store
                        .get_range(chunk_id, offset, len)
                        .map_err(SnapshotError::Store)?;
                    self.engine.on_meta_loaded(sst_id, &bytes)?;
                }
                CursorStep::NeedBlock {
                    sst_id,
                    chunk_id,
                    offset,
                    len,
                } => {
                    let bytes = store
                        .get_range(chunk_id, offset, len)
                        .map_err(SnapshotError::Store)?;
                    self.engine.on_block_loaded(sst_id, offset, &bytes)?;
                }
            }
        }

        Err(SnapshotError::TooManyReloads {
            chunk_id: self.chunk_id,
        })
    }

    /// Drain all remaining live `(key, value)` pairs from this split.
    pub fn collect_all(
        &mut self,
        store: &dyn ClusterMetaStore,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, SnapshotError> {
        let mut out = Vec::new();
        while let Some(kv) = self.next_kv(store)? {
            out.push(kv);
        }
        Ok(out)
    }
}

fn find_sst_in_cf(manifest: &LsmManifest, cf_id: u32, sst_id: u64) -> Option<&SstMeta> {
    let levels = manifest.cf_levels(cf_id)?;
    for level in levels {
        for sst in level {
            if sst.sst_id == sst_id {
                return Some(sst);
            }
        }
    }
    None
}
