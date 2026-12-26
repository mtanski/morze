//! Sans-IO LSM storage engine (`morze-lsm`) for immutable `snode` chunks,
//! `cnode` manifest CAS, and `reactor` stackful fibers.

#![forbid(unsafe_code)]

pub mod bloom;
pub mod cache;
pub mod cursor;
pub mod manifest;
pub mod sstable;

use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, VecDeque};
use std::fmt;

use rustc_hash::FxHashMap;

pub use bloom::{BloomError, BloomFilter, DEFAULT_BITS_PER_KEY};
pub use cache::{BlockCache, BlockKey};
pub use cursor::{CursorStep, LsmCursor};
pub use manifest::{
    LsmManifest, ManifestError, SplitManifestResult, SstMeta, MANIFEST_MAGIC, MANIFEST_VERSION,
    MAX_CFS, MAX_KEY_BYTES, MAX_LEVELS, MAX_SSTS_PER_LEVEL,
};
pub use sstable::{
    IndexEntry, SstBlock, SstBuildResult, SstBuilder, SstError, SstFooter, SstIndex, ValueEntry,
    DEFAULT_BLOCK_SIZE, SST_FOOTER_SIZE, SST_MAGIC, SST_VERSION,
};

/// Configuration knobs for [`LsmEngine`].
#[derive(Debug, Clone)]
pub struct LsmConfig {
    /// Total number of LSM levels (`levels[0]` = L0).
    pub num_levels: usize,
    /// Target uncompressed data block size for newly built SSTables.
    pub block_size: usize,
    /// Number of L0 SSTables that triggers an L0 -> L1 compaction.
    pub l0_compaction_trigger: usize,
    /// Byte threshold for L1; subsequent levels scale by `level_size_multiplier`.
    pub level_size_base_bytes: u64,
    /// Growth ratio between adjacent non-L0 level byte thresholds.
    pub level_size_multiplier: u64,
    /// Target maximum byte size for each output SSTable produced by compaction.
    pub target_sst_bytes: u64,
    /// Maximum number of decoded data blocks kept in the S3-FIFO [`BlockCache`].
    pub max_cached_blocks: usize,
    /// Bloom filter bits per key for newly built SSTables.
    pub bits_per_key: usize,
    /// Tombstone ratio (`tombstone_count / num_entries`) that triggers SST compaction.
    pub tombstone_compaction_ratio: f64,
    /// Estimated dead fraction outside `[clamp_low, clamp_high)` that triggers rewriting a shared SST.
    pub clamped_waste_threshold: f64,
}

impl Default for LsmConfig {
    fn default() -> Self {
        Self {
            num_levels: 4,
            block_size: DEFAULT_BLOCK_SIZE,
            l0_compaction_trigger: 4,
            level_size_base_bytes: 1024 * 1024,
            level_size_multiplier: 4,
            target_sst_bytes: 2 * 1024 * 1024,
            max_cached_blocks: 256,
            bits_per_key: DEFAULT_BITS_PER_KEY,
            tombstone_compaction_ratio: 0.25,
            clamped_waste_threshold: 0.50,
        }
    }
}

/// Errors returned by [`LsmEngine`] operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LsmError {
    /// SSTable decode or build failure.
    Sst(SstError),
    /// Manifest decode failure.
    Manifest(ManifestError),
    /// Referenced SSTable ID is not present in the current manifest.
    UnknownSst(u64),
    /// Caller supplied a byte slice whose length did not match the requested region.
    InvalidRegionLength {
        /// Expected byte length.
        expected: usize,
        /// Actual byte length supplied.
        actual: usize,
    },
    /// Required input SSTable bytes were omitted from a compaction call.
    MissingCompactionInput(u64),
}

impl fmt::Display for LsmError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LsmError::Sst(err) => write!(f, "{}", err),
            LsmError::Manifest(err) => write!(f, "{}", err),
            LsmError::UnknownSst(id) => write!(f, "unknown SSTable id {}", id),
            LsmError::InvalidRegionLength { expected, actual } => {
                write!(f, "invalid region length: expected {}, got {}", expected, actual)
            }
            LsmError::MissingCompactionInput(id) => {
                write!(f, "missing compaction input bytes for SSTable {}", id)
            }
        }
    }
}

impl std::error::Error for LsmError {}

impl From<SstError> for LsmError {
    fn from(err: SstError) -> Self {
        LsmError::Sst(err)
    }
}

impl From<ManifestError> for LsmError {
    fn from(err: ManifestError) -> Self {
        LsmError::Manifest(err)
    }
}

/// Result of a sans-IO point lookup via [`LsmEngine::get`] or [`LsmEngine::get_cf`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LsmGet {
    /// Lookup resolved (`Some(value)` if live, `None` if absent or deleted).
    Hit(Option<Vec<u8>>),
    /// Caller must fetch the SSTable metadata region (index + Bloom filter) and
    /// feed it to [`LsmEngine::on_meta_loaded`].
    NeedMeta {
        /// SSTable identifier.
        sst_id: u64,
        /// Hosting `snode` chunk identifier (full 128-bit).
        chunk_id: u128,
        /// Byte offset within the chunk/SSTable.
        offset: u64,
        /// Byte length to read.
        len: u32,
    },
    /// Caller must fetch the SSTable data block and feed it to
    /// [`LsmEngine::on_block_loaded`].
    NeedBlock {
        /// SSTable identifier.
        sst_id: u64,
        /// Hosting `snode` chunk identifier (full 128-bit).
        chunk_id: u128,
        /// Byte offset within the chunk/SSTable.
        offset: u64,
        /// Byte length to read.
        len: u32,
    },
}

/// Result of a sans-IO prefix scan via [`LsmEngine::scan_prefix`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LsmScan {
    /// Scan completed with up to `limit` live `(key, value)` pairs.
    Done(Vec<(Vec<u8>, Vec<u8>)>),
    /// Caller must fetch the SSTable metadata region and feed it to
    /// [`LsmEngine::on_meta_loaded`].
    NeedMeta {
        /// SSTable identifier.
        sst_id: u64,
        /// Hosting `snode` chunk identifier (full 128-bit).
        chunk_id: u128,
        /// Byte offset within the chunk/SSTable.
        offset: u64,
        /// Byte length to read.
        len: u32,
    },
    /// Caller must fetch the SSTable data block and feed it to
    /// [`LsmEngine::on_block_loaded`].
    NeedBlock {
        /// SSTable identifier.
        sst_id: u64,
        /// Hosting `snode` chunk identifier (full 128-bit).
        chunk_id: u128,
        /// Byte offset within the chunk/SSTable.
        offset: u64,
        /// Byte length to read.
        len: u32,
    },
}

/// Description of a compaction job selected by [`LsmEngine::pick_compaction`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionJob {
    /// Source LSM level.
    pub source_level: usize,
    /// Target LSM level (`source_level + 1`, or equal for self-rewrite).
    pub target_level: usize,
    /// All input SSTables participating in the merge (source + overlapping target).
    pub input_ssts: Vec<SstMeta>,
    /// True when no deeper level overlaps the compacted key range, allowing
    /// tombstones to be garbage-collected safely.
    pub is_bottom_level: bool,
}

/// Output produced by [`LsmEngine::build_compaction`] or [`LsmEngine::build_compaction_cf`].
#[derive(Debug, Clone)]
pub struct CompactionResult {
    /// Newly built immutable SSTables `(meta, bytes)` to persist to the target chunk.
    pub new_ssts: Vec<(SstMeta, Vec<u8>)>,
    /// Old SSTables superseded by this compaction (safe to GC after manifest CAS).
    pub obsolete_ssts: Vec<SstMeta>,
    /// Updated manifest ready for `cnode` CAS commit.
    pub new_manifest: LsmManifest,
}

#[derive(Debug, Clone)]
pub(crate) struct MemTable {
    pub(crate) entries: BTreeMap<Vec<u8>, ValueEntry>,
    pub(crate) max_lsn: u64,
}

#[derive(Debug, Default)]
struct CfMemTables {
    active: BTreeMap<Vec<u8>, ValueEntry>,
    active_max_lsn: u64,
    frozen: VecDeque<MemTable>,
}

pub(crate) struct CachedSstMeta {
    pub(crate) index: SstIndex,
    pub(crate) bloom: BloomFilter,
}

struct ScanState {
    prefix: Vec<u8>,
    cursor: Option<Vec<u8>>,
    limit: usize,
    done_ssts: BTreeSet<u64>,
    next_block_idx: HashMap<u64, usize>,
    merged: BTreeMap<Vec<u8>, ValueEntry>,
    cutoff: Option<Vec<u8>>,
    mem_merged: bool,
}

/// Maximum number of decoded SSTable metadata entries kept in `LsmEngine.meta_cache`.
const MAX_CACHED_META: usize = 16_384;

/// Sans-IO LSM storage engine managing MemTables, column families, SSTable metadata/block
/// caches, point lookups, bidirectional cursors, prefix scans, flushes, and leveled compaction.
pub struct LsmEngine {
    config: LsmConfig,
    manifest: LsmManifest,
    active_memtable: BTreeMap<Vec<u8>, ValueEntry>,
    active_max_lsn: u64,
    frozen_memtables: VecDeque<MemTable>,
    extra_cf_memtables: BTreeMap<u32, CfMemTables>,
    block_cache: BlockCache,
    meta_cache: FxHashMap<u64, CachedSstMeta>,
    meta_order: VecDeque<u64>,
    scan_state: Option<ScanState>,
}

impl LsmEngine {
    /// Create a fresh empty engine using `config`.
    pub fn new(config: LsmConfig) -> Self {
        let manifest = LsmManifest::new(config.num_levels);
        Self::open(config, manifest)
    }

    /// Open an engine from an existing durable [`LsmManifest`].
    pub fn open(config: LsmConfig, mut manifest: LsmManifest) -> Self {
        if manifest.levels.len() < config.num_levels {
            manifest.levels.resize_with(config.num_levels, Vec::new);
        }
        for levels in manifest.extra_cfs.values_mut() {
            if levels.len() < config.num_levels {
                levels.resize_with(config.num_levels, Vec::new);
            }
        }
        let cache_cap = config.max_cached_blocks.max(1);
        Self {
            config,
            manifest,
            active_memtable: BTreeMap::new(),
            active_max_lsn: 0,
            frozen_memtables: VecDeque::new(),
            extra_cf_memtables: BTreeMap::new(),
            block_cache: BlockCache::new(cache_cap),
            meta_cache: FxHashMap::default(),
            meta_order: VecDeque::new(),
            scan_state: None,
        }
    }

    /// Current engine configuration.
    pub fn config(&self) -> &LsmConfig {
        &self.config
    }

    /// Current in-memory manifest snapshot.
    pub fn manifest(&self) -> &LsmManifest {
        &self.manifest
    }

    /// Borrow the bounded S3-FIFO block cache for inspection or stats.
    pub fn block_cache(&self) -> &BlockCache {
        &self.block_cache
    }

    pub(crate) fn cached_meta(&self, sst_id: u64) -> Option<&CachedSstMeta> {
        self.meta_cache.get(&sst_id)
    }

    pub(crate) fn active_memtable_for_cf(&self, cf_id: u32) -> Option<&BTreeMap<Vec<u8>, ValueEntry>> {
        if cf_id == 0 {
            Some(&self.active_memtable)
        } else {
            self.extra_cf_memtables.get(&cf_id).map(|m| &m.active)
        }
    }

    pub(crate) fn frozen_memtables_for_cf(&self, cf_id: u32) -> Option<&VecDeque<MemTable>> {
        if cf_id == 0 {
            Some(&self.frozen_memtables)
        } else {
            self.extra_cf_memtables.get(&cf_id).map(|m| &m.frozen)
        }
    }

    /// Create a bidirectional sans-IO cursor over column family `0`.
    pub fn cursor(&self) -> LsmCursor<'_> {
        self.cursor_cf(0)
    }

    /// Create a bidirectional sans-IO cursor over `cf_id`.
    pub fn cursor_cf(&self, cf_id: u32) -> LsmCursor<'_> {
        LsmCursor::new(self, cf_id)
    }

    /// Number of entries currently in the active MemTable for CF `0`.
    pub fn active_memtable_len(&self) -> usize {
        self.active_memtable.len()
    }

    /// Number of frozen MemTables awaiting flush for CF `0`.
    pub fn frozen_memtable_count(&self) -> usize {
        self.frozen_memtables.len()
    }

    /// Insert or overwrite a key in CF `0`'s active MemTable.
    pub fn put(&mut self, key: Vec<u8>, val: Vec<u8>, lsn: u64) {
        self.put_cf(0, key, val, lsn);
    }

    /// Insert or overwrite a key in `cf_id`'s active MemTable.
    pub fn put_cf(&mut self, cf_id: u32, key: Vec<u8>, val: Vec<u8>, lsn: u64) {
        if cf_id == 0 {
            self.active_memtable.insert(key, ValueEntry::Put(val));
            if lsn > self.active_max_lsn {
                self.active_max_lsn = lsn;
            }
            self.scan_state = None;
        } else {
            let cf = self.extra_cf_memtables.entry(cf_id).or_default();
            cf.active.insert(key, ValueEntry::Put(val));
            if lsn > cf.active_max_lsn {
                cf.active_max_lsn = lsn;
            }
        }
    }

    /// Record a tombstone for `key` in CF `0`'s active MemTable.
    pub fn delete(&mut self, key: Vec<u8>, lsn: u64) {
        self.delete_cf(0, key, lsn);
    }

    /// Record a tombstone for `key` in `cf_id`'s active MemTable.
    pub fn delete_cf(&mut self, cf_id: u32, key: Vec<u8>, lsn: u64) {
        if cf_id == 0 {
            self.active_memtable.insert(key, ValueEntry::Tombstone);
            if lsn > self.active_max_lsn {
                self.active_max_lsn = lsn;
            }
            self.scan_state = None;
        } else {
            let cf = self.extra_cf_memtables.entry(cf_id).or_default();
            cf.active.insert(key, ValueEntry::Tombstone);
            if lsn > cf.active_max_lsn {
                cf.active_max_lsn = lsn;
            }
        }
    }

    /// Move all non-empty active MemTables (CF `0` and all extra CFs) into their frozen queues.
    pub fn freeze_memtable(&mut self) {
        self.freeze_memtable_cf(0);
        let cf_ids: Vec<u32> = self.extra_cf_memtables.keys().copied().collect();
        for cf_id in cf_ids {
            self.freeze_memtable_cf(cf_id);
        }
    }

    /// Move `cf_id`'s active MemTable into its frozen queue if non-empty.
    pub fn freeze_memtable_cf(&mut self, cf_id: u32) {
        if cf_id == 0 {
            if self.active_memtable.is_empty() {
                return;
            }
            let entries = std::mem::take(&mut self.active_memtable);
            let max_lsn = std::mem::take(&mut self.active_max_lsn);
            self.frozen_memtables.push_back(MemTable { entries, max_lsn });
            self.scan_state = None;
        } else if let Some(cf) = self.extra_cf_memtables.get_mut(&cf_id) {
            if cf.active.is_empty() {
                return;
            }
            let entries = std::mem::take(&mut cf.active);
            let max_lsn = std::mem::take(&mut cf.active_max_lsn);
            cf.frozen.push_back(MemTable { entries, max_lsn });
        }
    }

    /// Highest LSN in the oldest frozen MemTable for CF `0`, if one exists.
    pub fn oldest_frozen_lsn(&self) -> Option<u64> {
        self.frozen_memtables.front().map(|m| m.max_lsn)
    }

    /// Build an L0 SSTable from CF `0`'s oldest frozen MemTable without committing it.
    pub fn build_l0_sst(&mut self, chunk_id: u64) -> Option<(SstMeta, Vec<u8>)> {
        self.build_l0_sst_cf(0, chunk_id, 0)
    }

    /// Build an L0 SSTable from `cf_id`'s oldest frozen MemTable without committing it.
    ///
    /// Call [`LsmEngine::commit_flush_cf`] only after the returned bytes are durable.
    pub fn build_l0_sst_cf(
        &mut self,
        cf_id: u32,
        chunk_id: u64,
        chunk_id_hi: u64,
    ) -> Option<(SstMeta, Vec<u8>)> {
        let frozen = if cf_id == 0 {
            self.frozen_memtables.front()?
        } else {
            self.extra_cf_memtables.get(&cf_id)?.frozen.front()?
        };
        if frozen.entries.is_empty() {
            return None;
        }
        let mut builder = SstBuilder::with_bloom(self.config.block_size, self.config.bits_per_key);
        for (k, v) in &frozen.entries {
            builder
                .add(k.clone(), v.clone())
                .expect("BTreeMap keys are strictly sorted");
        }
        let built = builder.finish().expect("non-empty frozen MemTable builds");
        let sst_id = self.manifest.next_sst_id;
        self.manifest.next_sst_id += 1;

        let meta = SstMeta {
            sst_id,
            chunk_id,
            level: 0,
            size_bytes: built.bytes.len() as u64,
            min_key: built.min_key,
            max_key: built.max_key,
            num_entries: built.num_entries,
            footer_off: built.footer_off,
            index_off: built.index_off,
            index_len: built.index_len,
            bloom_off: built.bloom_off,
            bloom_len: built.bloom_len,
            chunk_id_hi,
            clamp_low: None,
            clamp_high: None,
            shared: false,
            tombstone_count: built.tombstone_count,
        };
        Some((meta, built.bytes))
    }

    /// Commit a flushed L0 SSTable into CF `0` and advance `wal_checkpoint_lsn`.
    pub fn commit_flush(&mut self, meta: SstMeta, checkpoint_lsn: u64) -> LsmManifest {
        self.commit_flush_cf(0, meta, checkpoint_lsn)
    }

    /// Commit a flushed L0 SSTable into `cf_id` and advance `wal_checkpoint_lsn`.
    pub fn commit_flush_cf(
        &mut self,
        cf_id: u32,
        meta: SstMeta,
        checkpoint_lsn: u64,
    ) -> LsmManifest {
        if cf_id == 0 {
            if !self.frozen_memtables.is_empty() {
                self.frozen_memtables.pop_front();
            }
            self.scan_state = None;
        } else if let Some(cf) = self.extra_cf_memtables.get_mut(&cf_id) {
            if !cf.frozen.is_empty() {
                cf.frozen.pop_front();
            }
            if cf.active.is_empty() && cf.frozen.is_empty() {
                self.extra_cf_memtables.remove(&cf_id);
            }
        }
        if meta.sst_id >= self.manifest.next_sst_id {
            self.manifest.next_sst_id = meta.sst_id + 1;
        }
        let levels = self.manifest.cf_levels_mut(cf_id, self.config.num_levels);
        levels[0].push(meta);
        let l0_len = levels[0].len();
        if l0_len >= 2 && levels[0][l0_len - 2].sst_id > levels[0][l0_len - 1].sst_id {
            levels[0].sort_by_key(|m| m.sst_id);
        }
        self.manifest.manifest_gen += 1;
        if checkpoint_lsn > self.manifest.wal_checkpoint_lsn {
            self.manifest.wal_checkpoint_lsn = checkpoint_lsn;
        }
        self.manifest.clone()
    }

    /// Feed raw index + Bloom metadata bytes loaded for `sst_id`.
    pub fn on_meta_loaded(&mut self, sst_id: u64, bytes: &[u8]) -> Result<(), LsmError> {
        let meta = self
            .manifest
            .find_sst(sst_id)
            .ok_or(LsmError::UnknownSst(sst_id))?
            .clone();
        let (region_off, region_len) = meta.meta_region();
        if bytes.len() != region_len as usize {
            return Err(LsmError::InvalidRegionLength {
                expected: region_len as usize,
                actual: bytes.len(),
            });
        }
        let idx_rel = meta
            .index_off
            .checked_sub(region_off)
            .ok_or(LsmError::Sst(SstError::Truncated))? as usize;
        let idx_end = idx_rel
            .checked_add(meta.index_len as usize)
            .ok_or(LsmError::Sst(SstError::Truncated))?;
        let bloom_rel = meta
            .bloom_off
            .checked_sub(region_off)
            .ok_or(LsmError::Sst(SstError::Truncated))? as usize;
        let bloom_end = bloom_rel
            .checked_add(meta.bloom_len as usize)
            .ok_or(LsmError::Sst(SstError::Truncated))?;
        if idx_end > bytes.len() || bloom_end > bytes.len() {
            return Err(LsmError::Sst(SstError::Truncated));
        }
        let index = SstIndex::decode(&bytes[idx_rel..idx_end])?;
        let bloom = BloomFilter::decode(&bytes[bloom_rel..bloom_end]).map_err(SstError::Bloom)?;
        self.insert_meta(sst_id, CachedSstMeta { index, bloom });
        Ok(())
    }

    fn insert_meta(&mut self, sst_id: u64, meta: CachedSstMeta) {
        if self.meta_cache.insert(sst_id, meta).is_none() {
            self.meta_order.push_back(sst_id);
        }
        while self.meta_cache.len() > MAX_CACHED_META {
            let Some(oldest) = self.meta_order.pop_front() else {
                break;
            };
            self.meta_cache.remove(&oldest);
        }
        if self.meta_order.len() > self.meta_cache.len().saturating_mul(2).max(MAX_CACHED_META) {
            self.meta_order.retain(|id| self.meta_cache.contains_key(id));
        }
    }

    /// Feed a raw data block loaded for `(sst_id, offset)` and verify its CRC32.
    pub fn on_block_loaded(
        &mut self,
        sst_id: u64,
        offset: u64,
        bytes: &[u8],
    ) -> Result<(), LsmError> {
        if self.manifest.find_sst(sst_id).is_none() {
            return Ok(());
        }
        let block = SstBlock::decode(bytes)?;
        self.block_cache.insert((sst_id, offset), block);
        Ok(())
    }

    /// Perform a sans-IO point lookup for `key` in CF `0`.
    pub fn get(&mut self, key: &[u8]) -> LsmGet {
        self.get_cf(0, key)
    }

    /// Perform a sans-IO point lookup for `key` in `cf_id`, respecting `[clamp_low, clamp_high)`.
    pub fn get_cf(&mut self, cf_id: u32, key: &[u8]) -> LsmGet {
        // 1. Active MemTable (newest).
        if let Some(active) = if cf_id == 0 {
            Some(&self.active_memtable)
        } else {
            self.extra_cf_memtables.get(&cf_id).map(|m| &m.active)
        } {
            if let Some(entry) = active.get(key) {
                return LsmGet::Hit(entry_to_opt(entry));
            }
        }

        // 2. Frozen MemTables (newest to oldest).
        if let Some(frozen_list) = if cf_id == 0 {
            Some(&self.frozen_memtables)
        } else {
            self.extra_cf_memtables.get(&cf_id).map(|m| &m.frozen)
        } {
            for frozen in frozen_list.iter().rev() {
                if let Some(entry) = frozen.entries.get(key) {
                    return LsmGet::Hit(entry_to_opt(entry));
                }
            }
        }

        let Some(levels) = self.manifest.cf_levels(cf_id) else {
            return LsmGet::Hit(None);
        };

        // 3. L0 SSTables (newest sst_id to oldest sst_id; may overlap).
        if let Some(l0) = levels.first() {
            for meta in l0.iter().rev().filter(|m| m.overlaps_key(key)) {
                match lookup_in_sst(&self.meta_cache, &mut self.block_cache, meta, key) {
                    SstLookup::Miss => continue,
                    SstLookup::Hit(val) => return LsmGet::Hit(val),
                    SstLookup::NeedMeta { offset, len } => {
                        return LsmGet::NeedMeta {
                            sst_id: meta.sst_id,
                            chunk_id: meta.chunk_id_128(),
                            offset,
                            len,
                        };
                    }
                    SstLookup::NeedBlock { offset, len } => {
                        return LsmGet::NeedBlock {
                            sst_id: meta.sst_id,
                            chunk_id: meta.chunk_id_128(),
                            offset,
                            len,
                        };
                    }
                }
            }
        }

        // 4. L1..Ln SSTables (non-overlapping within each level).
        for level in levels.iter().skip(1) {
            let idx = level.partition_point(|m| m.max_key.as_slice() < key);
            if let Some(meta) = level.get(idx) {
                if !meta.overlaps_key(key) {
                    continue;
                }
                match lookup_in_sst(&self.meta_cache, &mut self.block_cache, meta, key) {
                    SstLookup::Miss => continue,
                    SstLookup::Hit(val) => return LsmGet::Hit(val),
                    SstLookup::NeedMeta { offset, len } => {
                        return LsmGet::NeedMeta {
                            sst_id: meta.sst_id,
                            chunk_id: meta.chunk_id_128(),
                            offset,
                            len,
                        };
                    }
                    SstLookup::NeedBlock { offset, len } => {
                        return LsmGet::NeedBlock {
                            sst_id: meta.sst_id,
                            chunk_id: meta.chunk_id_128(),
                            offset,
                            len,
                        };
                    }
                }
            }
        }

        LsmGet::Hit(None)
    }

    /// Perform a sans-IO prefix scan (e.g., `readdir`) starting strictly after `cursor` in CF `0`.
    pub fn scan_prefix(
        &mut self,
        prefix: &[u8],
        cursor: Option<&[u8]>,
        limit: usize,
    ) -> LsmScan {
        if limit == 0 {
            self.scan_state = None;
            return LsmScan::Done(Vec::new());
        }

        let same_scan = self.scan_state.as_ref().is_some_and(|st| {
            st.prefix.as_slice() == prefix
                && st.cursor.as_deref() == cursor
                && st.limit == limit
        });
        if !same_scan {
            self.scan_state = Some(ScanState {
                prefix: prefix.to_vec(),
                cursor: cursor.map(|c| c.to_vec()),
                limit,
                done_ssts: BTreeSet::new(),
                next_block_idx: HashMap::new(),
                merged: BTreeMap::new(),
                cutoff: None,
                mem_merged: false,
            });
        }

        let mut state = self.scan_state.take().expect("scan_state initialized");

        // Merge in-memory tables once at the start of the scan (newest wins).
        if !state.mem_merged {
            let start = match cursor {
                Some(c) if c > prefix => c,
                _ => prefix,
            };
            let range = (std::ops::Bound::Included(start), std::ops::Bound::Unbounded);
            for (k, v) in self.active_memtable.range::<[u8], _>(range) {
                if !k.starts_with(prefix) {
                    break;
                }
                if key_matches_scan(k, prefix, cursor)
                    && !maybe_insert_merged(
                        &mut state.merged,
                        state.limit,
                        &mut state.cutoff,
                        k,
                        v,
                    )
                {
                    break;
                }
            }
            for frozen in self.frozen_memtables.iter().rev() {
                for (k, v) in frozen.entries.range::<[u8], _>(range) {
                    if !k.starts_with(prefix) {
                        break;
                    }
                    if key_matches_scan(k, prefix, cursor)
                        && !maybe_insert_merged(
                            &mut state.merged,
                            state.limit,
                            &mut state.cutoff,
                            k,
                            v,
                        )
                    {
                        break;
                    }
                }
            }
            state.mem_merged = true;
        }

        // Collect overlapping SSTables ordered newest-to-oldest.
        let mut ssts: Vec<SstMeta> = Vec::new();
        if let Some(l0) = self.manifest.levels.first() {
            let mut l0_hits: Vec<SstMeta> = l0
                .iter()
                .filter(|m| m.overlaps_prefix(prefix))
                .cloned()
                .collect();
            l0_hits.sort_by_key(|a| Reverse(a.sst_id));
            ssts.extend(l0_hits);
        }
        for level in self.manifest.levels.iter().skip(1) {
            for meta in level {
                if meta.overlaps_prefix(prefix) {
                    ssts.push(meta.clone());
                }
            }
        }

        for meta in ssts {
            if state.done_ssts.contains(&meta.sst_id) {
                continue;
            }
            let Some(cached_meta) = self.meta_cache.get(&meta.sst_id) else {
                let (offset, len) = meta.meta_region();
                self.scan_state = Some(state);
                return LsmScan::NeedMeta {
                    sst_id: meta.sst_id,
                    chunk_id: meta.chunk_id_128(),
                    offset,
                    len,
                };
            };

            let block_list = cached_meta.index.find_blocks_for_prefix(prefix);
            let mut idx = state.next_block_idx.get(&meta.sst_id).copied().unwrap_or(0);
            while idx < block_list.len() {
                let entry = &block_list[idx];
                let block_off = entry.offset;
                let block_len = entry.len;
                if let Some(c) = cursor {
                    if entry.last_key.as_slice() <= c {
                        idx += 1;
                        continue;
                    }
                }
                let Some(block) = self.block_cache.get((meta.sst_id, block_off)) else {
                    state.next_block_idx.insert(meta.sst_id, idx);
                    self.scan_state = Some(state);
                    return LsmScan::NeedBlock {
                        sst_id: meta.sst_id,
                        chunk_id: meta.chunk_id_128(),
                        offset: block_off,
                        len: block_len,
                    };
                };
                for (k, v) in block.entries() {
                    if !meta.is_in_bounds(k) {
                        continue;
                    }
                    if key_matches_scan(k, prefix, cursor)
                        && !maybe_insert_merged(
                            &mut state.merged,
                            state.limit,
                            &mut state.cutoff,
                            k,
                            v,
                        )
                    {
                        break;
                    }
                }
                idx += 1;
            }
            state.next_block_idx.remove(&meta.sst_id);
            state.done_ssts.insert(meta.sst_id);
        }

        let mut results = Vec::with_capacity(limit.min(state.merged.len()));
        for (k, v) in state.merged {
            if let ValueEntry::Put(val) = v {
                results.push((k, val));
                if results.len() >= limit {
                    break;
                }
            }
        }
        LsmScan::Done(results)
    }

    /// Select a compaction job for CF `0`.
    pub fn pick_compaction(&self) -> Option<CompactionJob> {
        self.pick_compaction_cf(0)
    }

    /// Select a compaction job for `cf_id` if L0 exceeds its trigger, any non-bottom
    /// level exceeds its byte budget, or any SST meets `tombstone_compaction_ratio`.
    pub fn pick_compaction_cf(&self, cf_id: u32) -> Option<CompactionJob> {
        let levels = self.manifest.cf_levels(cf_id)?;
        let num_levels = levels.len();
        if num_levels < 2 {
            return None;
        }

        // Priority 1: L0 -> L1 when L0 reaches the trigger count.
        if levels[0].len() >= self.config.l0_compaction_trigger {
            let mut inputs: Vec<SstMeta> = levels[0].clone();
            let (min_k, max_k, max_excl) = range_of(&inputs)?;
            for meta in &levels[1] {
                if meta.overlaps_range_bound(&min_k, &max_k, max_excl) {
                    inputs.push(meta.clone());
                }
            }
            let (full_min, full_max, full_max_excl) = range_of(&inputs)?;
            let is_bottom_level =
                !has_overlap_below(levels, 1, &full_min, &full_max, full_max_excl);
            return Some(CompactionJob {
                source_level: 0,
                target_level: 1,
                input_ssts: inputs,
                is_bottom_level,
            });
        }

        // Priority 2: L1..L(n-2) size-triggered compaction into L(level + 1).
        for level in 1..(num_levels - 1) {
            let total_bytes: u64 = levels[level].iter().map(|m| m.size_bytes).sum();
            let exp = (level - 1) as u32;
            let mult = self.config.level_size_multiplier.saturating_pow(exp);
            let threshold = self.config.level_size_base_bytes.saturating_mul(mult);
            if total_bytes > threshold && !levels[level].is_empty() {
                let seed = levels[level][0].clone();
                let mut inputs = vec![seed.clone()];
                for meta in &levels[level + 1] {
                    if meta.overlaps_meta(&seed) {
                        inputs.push(meta.clone());
                    }
                }
                let (full_min, full_max, full_max_excl) = range_of(&inputs)?;
                let is_bottom_level =
                    !has_overlap_below(levels, level + 1, &full_min, &full_max, full_max_excl);
                return Some(CompactionJob {
                    source_level: level,
                    target_level: level + 1,
                    input_ssts: inputs,
                    is_bottom_level,
                });
            }
        }

        // Priority 3: tombstone-ratio triggered compaction.
        if self.config.tombstone_compaction_ratio > 0.0 {
            for (lvl_idx, level) in levels.iter().enumerate() {
                for meta in level {
                    if meta.num_entries > 0
                        && meta.tombstone_ratio() >= self.config.tombstone_compaction_ratio
                    {
                        let target_level = (lvl_idx + 1).min(num_levels - 1);
                        let mut inputs = vec![meta.clone()];
                        if lvl_idx == 0 && target_level != 0 {
                            // Include all L0 SSTs so an older L0 SST can never remain above
                            // a newer compacted key in L1.
                            for other in &levels[0] {
                                if other.sst_id != meta.sst_id {
                                    inputs.push(other.clone());
                                }
                            }
                            let (min_k, max_k, max_excl) = range_of(&inputs)?;
                            for other in &levels[target_level] {
                                if other.overlaps_range_bound(&min_k, &max_k, max_excl) {
                                    inputs.push(other.clone());
                                }
                            }
                        } else if target_level != lvl_idx {
                            for other in &levels[target_level] {
                                if other.overlaps_meta(meta) {
                                    inputs.push(other.clone());
                                }
                            }
                        }
                        let (full_min, full_max, full_max_excl) = range_of(&inputs)?;
                        let is_bottom_level = !has_overlap_below(
                            levels,
                            target_level,
                            &full_min,
                            &full_max,
                            full_max_excl,
                        );
                        return Some(CompactionJob {
                            source_level: lvl_idx,
                            target_level,
                            input_ssts: inputs,
                            is_bottom_level,
                        });
                    }
                }
            }
        }

        None
    }

    /// Select a rewrite job for a `shared == true` SSTable in `cf_id` whose
    /// estimated dead fraction outside `[clamp_low, clamp_high)` exceeds
    /// `config.clamped_waste_threshold`.
    ///
    /// For L0 SSTs, this compacts all L0 SSTs plus overlapping L1 SSTs into L1 so
    /// newer L0 entries can never be shadowed by an older L0 SST.
    pub fn pick_clamped_rewrite_cf(&self, cf_id: u32) -> Option<CompactionJob> {
        let levels = self.manifest.cf_levels(cf_id)?;
        for (lvl_idx, level) in levels.iter().enumerate() {
            for meta in level {
                if !meta.shared || (meta.clamp_low.is_none() && meta.clamp_high.is_none()) {
                    continue;
                }
                let waste = self.estimate_clamped_waste(meta);
                if waste > self.config.clamped_waste_threshold {
                    if lvl_idx == 0 {
                        if levels.len() < 2 {
                            return None;
                        }
                        let mut inputs: Vec<SstMeta> = levels[0].clone();
                        let (min_k, max_k, max_excl) = range_of(&inputs)?;
                        for other in &levels[1] {
                            if other.overlaps_range_bound(&min_k, &max_k, max_excl) {
                                inputs.push(other.clone());
                            }
                        }
                        let (full_min, full_max, full_max_excl) = range_of(&inputs)?;
                        let is_bottom_level =
                            !has_overlap_below(levels, 1, &full_min, &full_max, full_max_excl);
                        return Some(CompactionJob {
                            source_level: 0,
                            target_level: 1,
                            input_ssts: inputs,
                            is_bottom_level,
                        });
                    }
                    let min_k = meta.effective_min();
                    let (max_k, max_excl) = meta.effective_max();
                    let is_bottom_level =
                        !has_overlap_below(levels, lvl_idx, min_k, max_k, max_excl);
                    return Some(CompactionJob {
                        source_level: lvl_idx,
                        target_level: lvl_idx,
                        input_ssts: vec![meta.clone()],
                        is_bottom_level,
                    });
                }
            }
        }
        None
    }

    fn estimate_clamped_waste(&self, meta: &SstMeta) -> f64 {
        if meta.is_empty_effective_range() {
            return 1.0;
        }
        // Prefer exact block-level estimate when index is cached.
        if let Some(cached) = self.meta_cache.get(&meta.sst_id) {
            let entries = cached.index.entries();
            if !entries.is_empty() {
                let mut dead = 0usize;
                for (idx, ie) in entries.iter().enumerate() {
                    let below_lo = meta
                        .clamp_low
                        .as_deref()
                        .is_some_and(|lo| ie.last_key.as_slice() < lo);
                    let above_hi = idx > 0
                        && meta
                            .clamp_high
                            .as_deref()
                            .is_some_and(|hi| entries[idx - 1].last_key.as_slice() >= hi);
                    if below_lo || above_hi {
                        dead += 1;
                    }
                }
                return dead as f64 / entries.len() as f64;
            }
        }
        // Fallback: byte-span estimate over common-prefix-stripped [min_key, max_key].
        estimate_key_span_waste(
            &meta.min_key,
            &meta.max_key,
            meta.clamp_low.as_deref(),
            meta.clamp_high.as_deref(),
        )
    }

    /// Build a compaction result for CF `0` from raw input SSTable bytes without mutating
    /// `self.manifest`, caches, or scan state.
    pub fn build_compaction(
        &self,
        job: &CompactionJob,
        sst_bytes: &[(u64, &[u8])],
        new_chunk_id: u64,
    ) -> Result<CompactionResult, LsmError> {
        let mut owned: HashMap<u64, Vec<u8>> = HashMap::with_capacity(sst_bytes.len());
        for &(id, bytes) in sst_bytes {
            owned.insert(id, bytes.to_vec());
        }
        self.build_compaction_cf(0, job, &owned, new_chunk_id as u128)
    }

    /// Build a compaction result for `cf_id` using a streaming `BinaryHeap` k-way merge
    /// that reads one data block per input SSTable at a time.
    ///
    /// Strictly filters emitted keys against each input SST's `[clamp_low, clamp_high)`.
    pub fn build_compaction_cf(
        &self,
        cf_id: u32,
        job: &CompactionJob,
        inputs: &HashMap<u64, Vec<u8>>,
        next_chunk_id: u128,
    ) -> Result<CompactionResult, LsmError> {
        // Sort input SSTs from newest to oldest:
        // - Lower level beats higher level.
        // - Within the same level, higher sst_id beats lower sst_id.
        let mut ordered_inputs = job.input_ssts.clone();
        ordered_inputs.sort_by(|a, b| {
            a.level
                .cmp(&b.level)
                .then_with(|| b.sst_id.cmp(&a.sst_id))
        });

        let mut readers: Vec<StreamingSstReader<'_>> = Vec::with_capacity(ordered_inputs.len());
        let mut heap: BinaryHeap<Reverse<MergeHeapItem>> = BinaryHeap::new();

        for (rank, meta) in ordered_inputs.iter().enumerate() {
            let bytes = inputs
                .get(&meta.sst_id)
                .map(|v| v.as_slice())
                .ok_or(LsmError::MissingCompactionInput(meta.sst_id))?;
            let mut reader = StreamingSstReader::new(
                bytes,
                meta.clamp_low.as_deref(),
                meta.clamp_high.as_deref(),
            )?;
            if let Some((key, value)) = reader.next_in_bounds()? {
                heap.push(Reverse(MergeHeapItem { key, rank, value }));
            }
            readers.push(reader);
        }

        let target_bytes = self.config.target_sst_bytes.max(1024) as usize;
        let chunk_lo = next_chunk_id as u64;
        let chunk_hi = (next_chunk_id >> 64) as u64;
        let mut new_ssts: Vec<(SstMeta, Vec<u8>)> = Vec::new();
        let mut next_id = self.manifest.next_sst_id;
        let mut builder = SstBuilder::with_bloom(self.config.block_size, self.config.bits_per_key);

        while let Some(Reverse(winner)) = heap.pop() {
            // Advance winning reader.
            if let Some((next_k, next_v)) = readers[winner.rank].next_in_bounds()? {
                heap.push(Reverse(MergeHeapItem {
                    key: next_k,
                    rank: winner.rank,
                    value: next_v,
                }));
            }

            // Discard older duplicates for the exact same key and advance their readers.
            while let Some(Reverse(peeked)) = heap.peek() {
                if peeked.key != winner.key {
                    break;
                }
                let Reverse(dup) = heap.pop().expect("peeked item exists");
                if let Some((next_k, next_v)) = readers[dup.rank].next_in_bounds()? {
                    heap.push(Reverse(MergeHeapItem {
                        key: next_k,
                        rank: dup.rank,
                        value: next_v,
                    }));
                }
            }

            if job.is_bottom_level && matches!(winner.value, ValueEntry::Tombstone) {
                continue;
            }

            builder.add(winner.key, winner.value)?;
            if builder.estimated_bytes() >= target_bytes {
                let built = builder.finish()?;
                let meta = SstMeta {
                    sst_id: next_id,
                    chunk_id: chunk_lo,
                    level: job.target_level as u32,
                    size_bytes: built.bytes.len() as u64,
                    min_key: built.min_key,
                    max_key: built.max_key,
                    num_entries: built.num_entries,
                    footer_off: built.footer_off,
                    index_off: built.index_off,
                    index_len: built.index_len,
                    bloom_off: built.bloom_off,
                    bloom_len: built.bloom_len,
                    chunk_id_hi: chunk_hi,
                    clamp_low: None,
                    clamp_high: None,
                    shared: false,
                    tombstone_count: built.tombstone_count,
                };
                next_id += 1;
                new_ssts.push((meta, built.bytes));
                builder = SstBuilder::with_bloom(self.config.block_size, self.config.bits_per_key);
            }
        }

        if !builder.is_empty() {
            let built = builder.finish()?;
            let meta = SstMeta {
                sst_id: next_id,
                chunk_id: chunk_lo,
                level: job.target_level as u32,
                size_bytes: built.bytes.len() as u64,
                min_key: built.min_key,
                max_key: built.max_key,
                num_entries: built.num_entries,
                footer_off: built.footer_off,
                index_off: built.index_off,
                index_len: built.index_len,
                bloom_off: built.bloom_off,
                bloom_len: built.bloom_len,
                chunk_id_hi: chunk_hi,
                clamp_low: None,
                clamp_high: None,
                shared: false,
                tombstone_count: built.tombstone_count,
            };
            next_id += 1;
            new_ssts.push((meta, built.bytes));
        }

        let obsolete_ids: BTreeSet<u64> = job.input_ssts.iter().map(|m| m.sst_id).collect();
        let mut new_manifest = self.manifest.clone();
        let min_levels = job.source_level.max(job.target_level) + 1;
        let levels = new_manifest.cf_levels_mut(cf_id, min_levels);
        levels[job.source_level].retain(|m| !obsolete_ids.contains(&m.sst_id));
        if job.target_level != job.source_level {
            levels[job.target_level].retain(|m| !obsolete_ids.contains(&m.sst_id));
        }
        for (meta, _) in &new_ssts {
            levels[job.target_level].push(meta.clone());
        }
        if job.target_level == 0 {
            levels[0].sort_by_key(|m| m.sst_id);
        } else {
            levels[job.target_level].sort_by(|a, b| a.min_key.cmp(&b.min_key));
        }
        new_manifest.next_sst_id = next_id;
        new_manifest.manifest_gen += 1;

        Ok(CompactionResult {
            new_ssts,
            obsolete_ssts: job.input_ssts.clone(),
            new_manifest,
        })
    }

    /// Commit a compaction for CF `0` whose new SSTables are durable and whose manifest
    /// CAS has succeeded.
    pub fn commit_compaction(&mut self, new_manifest: LsmManifest, obsolete_ssts: &[SstMeta]) {
        self.commit_compaction_cf(0, new_manifest, obsolete_ssts);
    }

    /// Commit a compaction for `cf_id`, evicting obsolete SSTs from caches.
    pub fn commit_compaction_cf(
        &mut self,
        cf_id: u32,
        new_manifest: LsmManifest,
        obsolete_ssts: &[SstMeta],
    ) {
        self.manifest = new_manifest;
        for meta in obsolete_ssts {
            self.block_cache.evict_sst(meta.sst_id);
            self.meta_cache.remove(&meta.sst_id);
        }
        if self.meta_order.len() > self.meta_cache.len().saturating_mul(2) {
            self.meta_order.retain(|id| self.meta_cache.contains_key(id));
        }
        if cf_id == 0 {
            self.scan_state = None;
        }
    }

    /// Drop a column family's memtables, manifest SST entries, and cached blocks/meta.
    ///
    /// Returns the removed [`SstMeta`] entries for garbage collection.
    pub fn drop_cf(&mut self, cf_id: u32) -> Vec<SstMeta> {
        if cf_id == 0 {
            self.active_memtable.clear();
            self.active_max_lsn = 0;
            self.frozen_memtables.clear();
            self.scan_state = None;
        } else {
            self.extra_cf_memtables.remove(&cf_id);
        }
        let removed = self.manifest.drop_cf(cf_id);
        for meta in &removed {
            self.block_cache.evict_sst(meta.sst_id);
            self.meta_cache.remove(&meta.sst_id);
        }
        if self.meta_order.len() > self.meta_cache.len().saturating_mul(2) {
            self.meta_order.retain(|id| self.meta_cache.contains_key(id));
        }
        removed
    }
}

struct MergeHeapItem {
    key: Vec<u8>,
    rank: usize,
    value: ValueEntry,
}

impl PartialEq for MergeHeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.rank == other.rank
    }
}

impl Eq for MergeHeapItem {}

impl PartialOrd for MergeHeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for MergeHeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key
            .cmp(&other.key)
            .then_with(|| self.rank.cmp(&other.rank))
    }
}

struct StreamingSstReader<'a> {
    bytes: &'a [u8],
    footer_start: usize,
    index: SstIndex,
    next_block_idx: usize,
    current_entries: std::vec::IntoIter<(Vec<u8>, ValueEntry)>,
    clamp_low: Option<&'a [u8]>,
    clamp_high: Option<&'a [u8]>,
    done: bool,
}

impl<'a> StreamingSstReader<'a> {
    fn new(
        bytes: &'a [u8],
        clamp_low: Option<&'a [u8]>,
        clamp_high: Option<&'a [u8]>,
    ) -> Result<Self, LsmError> {
        if bytes.len() < SST_FOOTER_SIZE {
            return Err(LsmError::Sst(SstError::Truncated));
        }
        let footer_start = bytes.len() - SST_FOOTER_SIZE;
        let footer = SstFooter::decode(&bytes[footer_start..])?;
        let idx_start = footer.index_off as usize;
        let idx_end = idx_start
            .checked_add(footer.index_len as usize)
            .ok_or(LsmError::Sst(SstError::Truncated))?;
        if idx_end > footer_start {
            return Err(LsmError::Sst(SstError::Truncated));
        }
        let index = SstIndex::decode(&bytes[idx_start..idx_end])?;
        let next_block_idx = match clamp_low {
            Some(lo) => index.find_block_idx(lo).unwrap_or(index.entries().len()),
            None => 0,
        };
        Ok(Self {
            bytes,
            footer_start,
            index,
            next_block_idx,
            current_entries: Vec::new().into_iter(),
            clamp_low,
            clamp_high,
            done: false,
        })
    }

    fn next_in_bounds(&mut self) -> Result<Option<(Vec<u8>, ValueEntry)>, LsmError> {
        if self.done {
            return Ok(None);
        }
        loop {
            for (k, v) in self.current_entries.by_ref() {
                if let Some(hi) = self.clamp_high {
                    if k.as_slice() >= hi {
                        self.done = true;
                        self.current_entries = Vec::new().into_iter();
                        return Ok(None);
                    }
                }
                if let Some(lo) = self.clamp_low {
                    if k.as_slice() < lo {
                        continue;
                    }
                }
                return Ok(Some((k, v)));
            }

            let idx_entries = self.index.entries();
            if self.next_block_idx >= idx_entries.len() {
                self.done = true;
                return Ok(None);
            }
            let ie = &idx_entries[self.next_block_idx];
            self.next_block_idx += 1;
            let b_start = ie.offset as usize;
            let b_end = b_start
                .checked_add(ie.len as usize)
                .ok_or(LsmError::Sst(SstError::Truncated))?;
            if b_end > self.footer_start {
                return Err(LsmError::Sst(SstError::Truncated));
            }
            self.current_entries = SstBlock::decode(&self.bytes[b_start..b_end])?
                .into_entries()
                .into_iter();
        }
    }
}

enum SstLookup {
    Miss,
    Hit(Option<Vec<u8>>),
    NeedMeta { offset: u64, len: u32 },
    NeedBlock { offset: u64, len: u32 },
}

fn lookup_in_sst(
    meta_cache: &FxHashMap<u64, CachedSstMeta>,
    block_cache: &mut BlockCache,
    meta: &SstMeta,
    key: &[u8],
) -> SstLookup {
    let Some(cached_meta) = meta_cache.get(&meta.sst_id) else {
        let (offset, len) = meta.meta_region();
        return SstLookup::NeedMeta { offset, len };
    };
    if !cached_meta.bloom.may_contain(key) {
        return SstLookup::Miss;
    }
    let Some(idx_entry) = cached_meta.index.find_block(key) else {
        return SstLookup::Miss;
    };
    let block_off = idx_entry.offset;
    let block_len = idx_entry.len;
    let Some(block) = block_cache.get((meta.sst_id, block_off)) else {
        return SstLookup::NeedBlock {
            offset: block_off,
            len: block_len,
        };
    };
    match block.get(key) {
        Some(entry) => SstLookup::Hit(entry_to_opt(entry)),
        None => SstLookup::Miss,
    }
}

#[inline]
fn entry_to_opt(entry: &ValueEntry) -> Option<Vec<u8>> {
    match entry {
        ValueEntry::Put(val) => Some(val.clone()),
        ValueEntry::Tombstone => None,
    }
}

#[inline]
fn key_matches_scan(key: &[u8], prefix: &[u8], cursor: Option<&[u8]>) -> bool {
    if !key.starts_with(prefix) {
        return false;
    }
    if let Some(c) = cursor {
        if key <= c {
            return false;
        }
    }
    true
}

fn maybe_insert_merged(
    merged: &mut BTreeMap<Vec<u8>, ValueEntry>,
    limit: usize,
    cutoff: &mut Option<Vec<u8>>,
    k: &[u8],
    v: &ValueEntry,
) -> bool {
    if !merged.contains_key(k) {
        if cutoff.as_deref().is_some_and(|c| k > c) {
            return false;
        }
        merged.insert(k.to_vec(), v.clone());
        if matches!(v, ValueEntry::Put(_)) {
            *cutoff = prune_merged(merged, limit);
        }
    }
    true
}

fn prune_merged(merged: &mut BTreeMap<Vec<u8>, ValueEntry>, limit: usize) -> Option<Vec<u8>> {
    let mut live = 0usize;
    let mut cutoff = None;
    for (k, v) in merged.iter() {
        if matches!(v, ValueEntry::Put(_)) {
            live += 1;
            if live == limit {
                cutoff = Some(k.clone());
                break;
            }
        }
    }
    if let Some(ref c) = cutoff {
        let tail = merged.split_off(c);
        if let Some((k, v)) = tail.into_iter().next() {
            merged.insert(k, v);
        }
    }
    cutoff
}

fn has_overlap_below(
    levels: &[Vec<SstMeta>],
    level: usize,
    min_key: &[u8],
    max_key: &[u8],
    max_exclusive: bool,
) -> bool {
    for deeper in levels.iter().skip(level + 1) {
        if deeper
            .iter()
            .any(|m| m.overlaps_range_bound(min_key, max_key, max_exclusive))
        {
            return true;
        }
    }
    false
}

fn range_of(ssts: &[SstMeta]) -> Option<(Vec<u8>, Vec<u8>, bool)> {
    let mut iter = ssts.iter().filter(|m| !m.is_empty_effective_range());
    let first = match iter.next() {
        Some(m) => m,
        None => {
            let f = ssts.first()?;
            let (max_k, max_excl) = f.effective_max();
            return Some((f.effective_min().to_vec(), max_k.to_vec(), max_excl));
        }
    };
    let mut min_k = first.effective_min();
    let (mut max_k, mut max_excl) = first.effective_max();
    for meta in iter {
        let em = meta.effective_min();
        if em < min_k {
            min_k = em;
        }
        let (eh, eh_excl) = meta.effective_max();
        match eh.cmp(max_k) {
            Ordering::Greater => {
                max_k = eh;
                max_excl = eh_excl;
            }
            Ordering::Equal => {
                // If either SST includes the boundary key, the union is inclusive.
                max_excl = max_excl && eh_excl;
            }
            Ordering::Less => {}
        }
    }
    Some((min_k.to_vec(), max_k.to_vec(), max_excl))
}

fn key_to_u64_prefix(key: &[u8], common_prefix_len: usize) -> u64 {
    let mut buf = [0u8; 8];
    let slice = if common_prefix_len < key.len() {
        &key[common_prefix_len..]
    } else {
        &[]
    };
    let n = slice.len().min(8);
    buf[..n].copy_from_slice(&slice[..n]);
    u64::from_be_bytes(buf)
}

fn estimate_key_span_waste(
    min_key: &[u8],
    max_key: &[u8],
    clamp_low: Option<&[u8]>,
    clamp_high: Option<&[u8]>,
) -> f64 {
    let mut common = 0usize;
    let max_common = min_key.len().min(max_key.len());
    while common < max_common && min_key[common] == max_key[common] {
        common += 1;
    }
    let full_lo = key_to_u64_prefix(min_key, common);
    let full_hi = key_to_u64_prefix(max_key, common);
    if full_hi <= full_lo {
        return 0.0;
    }
    let eff_lo = match clamp_low {
        Some(lo) if lo > min_key => key_to_u64_prefix(lo, common).clamp(full_lo, full_hi),
        _ => full_lo,
    };
    let eff_hi = match clamp_high {
        Some(hi) if hi <= max_key => key_to_u64_prefix(hi, common).clamp(full_lo, full_hi),
        _ => full_hi,
    };
    if eff_hi <= eff_lo {
        return 1.0;
    }
    let full_span = (full_hi - full_lo) as f64;
    let live_span = (eff_hi - eff_lo) as f64;
    (1.0 - (live_span / full_span)).clamp(0.0, 1.0)
}
