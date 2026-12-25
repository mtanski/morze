//! Sans-IO LSM storage engine (`morze-lsm`) for immutable `snode` chunks,
//! `cnode` manifest CAS, and `reactor` stackful fibers.

#![forbid(unsafe_code)]

pub mod bloom;
pub mod cache;
pub mod manifest;
pub mod sstable;

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fmt;

use rustc_hash::FxHashMap;

pub use bloom::{BloomError, BloomFilter, DEFAULT_BITS_PER_KEY};
pub use cache::{BlockCache, BlockKey};
pub use manifest::{LsmManifest, ManifestError, SstMeta, MANIFEST_MAGIC, MANIFEST_VERSION};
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

/// Result of a sans-IO point lookup via [`LsmEngine::get`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LsmGet {
    /// Lookup resolved (`Some(value)` if live, `None` if absent or deleted).
    Hit(Option<Vec<u8>>),
    /// Caller must fetch the SSTable metadata region (index + Bloom filter) and
    /// feed it to [`LsmEngine::on_meta_loaded`].
    NeedMeta {
        /// SSTable identifier.
        sst_id: u64,
        /// Hosting `snode` chunk identifier.
        chunk_id: u64,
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
        /// Hosting `snode` chunk identifier.
        chunk_id: u64,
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
        /// Hosting `snode` chunk identifier.
        chunk_id: u64,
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
        /// Hosting `snode` chunk identifier.
        chunk_id: u64,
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
    /// Target LSM level (`source_level + 1`).
    pub target_level: usize,
    /// All input SSTables participating in the merge (source + overlapping target).
    pub input_ssts: Vec<SstMeta>,
    /// True when no deeper level overlaps the compacted key range, allowing
    /// tombstones to be garbage-collected safely.
    pub is_bottom_level: bool,
}

/// Output produced by [`LsmEngine::build_compaction`].
#[derive(Debug, Clone)]
pub struct CompactionResult {
    /// Newly built immutable SSTables `(meta, bytes)` to persist to `new_chunk_id`.
    pub new_ssts: Vec<(SstMeta, Vec<u8>)>,
    /// Old SSTables superseded by this compaction (safe to GC after manifest CAS).
    pub obsolete_ssts: Vec<SstMeta>,
    /// Updated manifest ready for `cnode` CAS commit.
    pub new_manifest: LsmManifest,
}

#[derive(Debug, Clone)]
struct MemTable {
    entries: BTreeMap<Vec<u8>, ValueEntry>,
    max_lsn: u64,
}

struct CachedSstMeta {
    index: SstIndex,
    bloom: BloomFilter,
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

/// Sans-IO LSM storage engine managing MemTables, SSTable metadata/block caches,
/// point lookups, prefix scans, flushes, and leveled compaction.
pub struct LsmEngine {
    config: LsmConfig,
    manifest: LsmManifest,
    active_memtable: BTreeMap<Vec<u8>, ValueEntry>,
    active_max_lsn: u64,
    frozen_memtables: VecDeque<MemTable>,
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
            manifest
                .levels
                .resize_with(config.num_levels, Vec::new);
        }
        let cache_cap = config.max_cached_blocks.max(1);
        Self {
            config,
            manifest,
            active_memtable: BTreeMap::new(),
            active_max_lsn: 0,
            frozen_memtables: VecDeque::new(),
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

    /// Borrow the bounded LRU block cache for inspection or stats.
    pub fn block_cache(&self) -> &BlockCache {
        &self.block_cache
    }

    /// Number of entries currently in the active MemTable.
    pub fn active_memtable_len(&self) -> usize {
        self.active_memtable.len()
    }

    /// Number of frozen MemTables awaiting flush.
    pub fn frozen_memtable_count(&self) -> usize {
        self.frozen_memtables.len()
    }

    /// Insert or overwrite a key in the active MemTable.
    pub fn put(&mut self, key: Vec<u8>, val: Vec<u8>, lsn: u64) {
        self.active_memtable.insert(key, ValueEntry::Put(val));
        if lsn > self.active_max_lsn {
            self.active_max_lsn = lsn;
        }
        self.scan_state = None;
    }

    /// Record a tombstone for `key` in the active MemTable.
    pub fn delete(&mut self, key: Vec<u8>, lsn: u64) {
        self.active_memtable.insert(key, ValueEntry::Tombstone);
        if lsn > self.active_max_lsn {
            self.active_max_lsn = lsn;
        }
        self.scan_state = None;
    }

    /// Move the active MemTable into the frozen queue if non-empty.
    pub fn freeze_memtable(&mut self) {
        if self.active_memtable.is_empty() {
            return;
        }
        let entries = std::mem::take(&mut self.active_memtable);
        let max_lsn = std::mem::take(&mut self.active_max_lsn);
        self.frozen_memtables.push_back(MemTable { entries, max_lsn });
        self.scan_state = None;
    }

    /// Highest LSN in the oldest frozen MemTable, if one exists.
    pub fn oldest_frozen_lsn(&self) -> Option<u64> {
        self.frozen_memtables.front().map(|m| m.max_lsn)
    }

    /// Build an L0 SSTable from the oldest frozen MemTable without committing it.
    ///
    /// Call [`LsmEngine::commit_flush`] only after the returned bytes are durable.
    pub fn build_l0_sst(&mut self, chunk_id: u64) -> Option<(SstMeta, Vec<u8>)> {
        let frozen = self.frozen_memtables.front()?;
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
        };
        Some((meta, built.bytes))
    }

    /// Commit a flushed L0 SSTable into the manifest and advance `wal_checkpoint_lsn`.
    pub fn commit_flush(&mut self, meta: SstMeta, checkpoint_lsn: u64) -> LsmManifest {
        if !self.frozen_memtables.is_empty() {
            self.frozen_memtables.pop_front();
        }
        if meta.sst_id >= self.manifest.next_sst_id {
            self.manifest.next_sst_id = meta.sst_id + 1;
        }
        if self.manifest.levels.is_empty() {
            self.manifest.levels.push(Vec::new());
        }
        self.manifest.levels[0].push(meta);
        self.manifest.manifest_gen += 1;
        if checkpoint_lsn > self.manifest.wal_checkpoint_lsn {
            self.manifest.wal_checkpoint_lsn = checkpoint_lsn;
        }
        self.scan_state = None;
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
        let idx_rel = (meta.index_off - region_off) as usize;
        let idx_end = idx_rel + meta.index_len as usize;
        let bloom_rel = (meta.bloom_off - region_off) as usize;
        let bloom_end = bloom_rel + meta.bloom_len as usize;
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

    /// Perform a sans-IO point lookup for `key`.
    pub fn get(&mut self, key: &[u8]) -> LsmGet {
        // 1. Active MemTable (newest).
        if let Some(entry) = self.active_memtable.get(key) {
            return LsmGet::Hit(entry_to_opt(entry));
        }

        // 2. Frozen MemTables (newest to oldest).
        for frozen in self.frozen_memtables.iter().rev() {
            if let Some(entry) = frozen.entries.get(key) {
                return LsmGet::Hit(entry_to_opt(entry));
            }
        }

        // 3. L0 SSTables (newest sst_id to oldest sst_id; may overlap).
        if let Some(l0) = self.manifest.levels.first() {
            let mut l0_candidates: Vec<&SstMeta> =
                l0.iter().filter(|m| m.overlaps_key(key)).collect();
            l0_candidates.sort_by_key(|a| std::cmp::Reverse(a.sst_id));
            for meta in l0_candidates {
                match lookup_in_sst(&self.meta_cache, &mut self.block_cache, meta, key) {
                    SstLookup::Miss => continue,
                    SstLookup::Hit(val) => return LsmGet::Hit(val),
                    SstLookup::NeedMeta { offset, len } => {
                        return LsmGet::NeedMeta {
                            sst_id: meta.sst_id,
                            chunk_id: meta.chunk_id,
                            offset,
                            len,
                        };
                    }
                    SstLookup::NeedBlock { offset, len } => {
                        return LsmGet::NeedBlock {
                            sst_id: meta.sst_id,
                            chunk_id: meta.chunk_id,
                            offset,
                            len,
                        };
                    }
                }
            }
        }

        // 4. L1..Ln SSTables (non-overlapping within each level).
        for level in self.manifest.levels.iter().skip(1) {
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
                            chunk_id: meta.chunk_id,
                            offset,
                            len,
                        };
                    }
                    SstLookup::NeedBlock { offset, len } => {
                        return LsmGet::NeedBlock {
                            sst_id: meta.sst_id,
                            chunk_id: meta.chunk_id,
                            offset,
                            len,
                        };
                    }
                }
            }
        }

        LsmGet::Hit(None)
    }

    /// Perform a sans-IO prefix scan (e.g., `readdir`) starting strictly after `cursor`.
    ///
    /// Performs a priority merge across active MemTable, frozen MemTables, L0, and L1..Ln,
    /// suppressing tombstones and shadowed keys. Progresses cleanly even when `max_cached_blocks`
    /// is smaller than the number of overlapping SSTables.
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
                if key_matches_scan(k, prefix, cursor) {
                    if !maybe_insert_merged(
                        &mut state.merged,
                        state.limit,
                        &mut state.cutoff,
                        k,
                        v,
                    ) {
                        break;
                    }
                }
            }
            for frozen in self.frozen_memtables.iter().rev() {
                for (k, v) in frozen.entries.range::<[u8], _>(range) {
                    if !k.starts_with(prefix) {
                        break;
                    }
                    if key_matches_scan(k, prefix, cursor) {
                        if !maybe_insert_merged(
                            &mut state.merged,
                            state.limit,
                            &mut state.cutoff,
                            k,
                            v,
                        ) {
                            break;
                        }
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
            l0_hits.sort_by_key(|a| std::cmp::Reverse(a.sst_id));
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
                    chunk_id: meta.chunk_id,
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
                        chunk_id: meta.chunk_id,
                        offset: block_off,
                        len: block_len,
                    };
                };
                for (k, v) in block.entries() {
                    if key_matches_scan(k, prefix, cursor) {
                        if !maybe_insert_merged(
                            &mut state.merged,
                            state.limit,
                            &mut state.cutoff,
                            k,
                            v,
                        ) {
                            break;
                        }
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

    /// Select a compaction job if L0 exceeds its trigger or any non-bottom level exceeds
    /// its target byte budget.
    pub fn pick_compaction(&self) -> Option<CompactionJob> {
        let num_levels = self.manifest.levels.len();
        if num_levels < 2 {
            return None;
        }

        // Priority 1: L0 -> L1 when L0 reaches the trigger count.
        if self.manifest.levels[0].len() >= self.config.l0_compaction_trigger {
            let mut inputs: Vec<SstMeta> = self.manifest.levels[0].clone();
            let (min_k, max_k) = range_of(&inputs)?;
            for meta in &self.manifest.levels[1] {
                if meta.overlaps_range(&min_k, &max_k) {
                    inputs.push(meta.clone());
                }
            }
            let (full_min, full_max) = range_of(&inputs)?;
            let is_bottom_level = !self.has_overlap_below(1, &full_min, &full_max);
            return Some(CompactionJob {
                source_level: 0,
                target_level: 1,
                input_ssts: inputs,
                is_bottom_level,
            });
        }

        // Priority 2: L1..L(n-2) size-triggered compaction into L(level + 1).
        for level in 1..(num_levels - 1) {
            let total_bytes: u64 = self.manifest.levels[level]
                .iter()
                .map(|m| m.size_bytes)
                .sum();
            let exp = (level - 1) as u32;
            let mult = self.config.level_size_multiplier.saturating_pow(exp);
            let threshold = self.config.level_size_base_bytes.saturating_mul(mult);
            if total_bytes > threshold && !self.manifest.levels[level].is_empty() {
                let seed = self.manifest.levels[level][0].clone();
                let mut inputs = vec![seed.clone()];
                for meta in &self.manifest.levels[level + 1] {
                    if meta.overlaps_range(&seed.min_key, &seed.max_key) {
                        inputs.push(meta.clone());
                    }
                }
                let (full_min, full_max) = range_of(&inputs)?;
                let is_bottom_level = !self.has_overlap_below(level + 1, &full_min, &full_max);
                return Some(CompactionJob {
                    source_level: level,
                    target_level: level + 1,
                    input_ssts: inputs,
                    is_bottom_level,
                });
            }
        }

        None
    }

    fn has_overlap_below(&self, level: usize, min_key: &[u8], max_key: &[u8]) -> bool {
        for deeper in self.manifest.levels.iter().skip(level + 1) {
            if deeper.iter().any(|m| m.overlaps_range(min_key, max_key)) {
                return true;
            }
        }
        false
    }

    /// Build a compaction result from raw input SSTable bytes without mutating
    /// `self.manifest`, caches, or scan state.
    ///
    /// Call [`LsmEngine::commit_compaction`] only after the new SSTable chunks
    /// are durable and the manifest CAS succeeds.
    pub fn build_compaction(
        &self,
        job: &CompactionJob,
        sst_bytes: &[(u64, &[u8])],
        new_chunk_id: u64,
    ) -> Result<CompactionResult, LsmError> {
        let byte_map: HashMap<u64, &[u8]> = sst_bytes.iter().copied().collect();

        // Sort input SSTs from newest to oldest:
        // - Lower level beats higher level.
        // - Within L0, higher sst_id beats lower sst_id.
        let mut ordered_inputs = job.input_ssts.clone();
        ordered_inputs.sort_by(|a, b| {
            a.level
                .cmp(&b.level)
                .then_with(|| b.sst_id.cmp(&a.sst_id))
        });

        let mut merged: BTreeMap<Vec<u8>, ValueEntry> = BTreeMap::new();
        for meta in &ordered_inputs {
            let bytes = byte_map
                .get(&meta.sst_id)
                .copied()
                .ok_or(LsmError::MissingCompactionInput(meta.sst_id))?;
            let entries = decode_all_entries(bytes)?;
            for (k, v) in entries {
                merged.entry(k).or_insert(v);
            }
        }

        if job.is_bottom_level {
            merged.retain(|_, v| !matches!(v, ValueEntry::Tombstone));
        }

        let target_bytes = self.config.target_sst_bytes.max(1024) as usize;
        let mut new_ssts: Vec<(SstMeta, Vec<u8>)> = Vec::new();
        let mut next_id = self.manifest.next_sst_id;

        if !merged.is_empty() {
            let mut builder =
                SstBuilder::with_bloom(self.config.block_size, self.config.bits_per_key);
            for (k, v) in merged {
                builder.add(k, v)?;
                if builder.estimated_bytes() >= target_bytes {
                    let built = builder.finish()?;
                    let meta = SstMeta {
                        sst_id: next_id,
                        chunk_id: new_chunk_id,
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
                    };
                    next_id += 1;
                    new_ssts.push((meta, built.bytes));
                    builder =
                        SstBuilder::with_bloom(self.config.block_size, self.config.bits_per_key);
                }
            }
            if !builder.is_empty() {
                let built = builder.finish()?;
                let meta = SstMeta {
                    sst_id: next_id,
                    chunk_id: new_chunk_id,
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
                };
                next_id += 1;
                new_ssts.push((meta, built.bytes));
            }
        }

        let obsolete_ids: BTreeSet<u64> = job.input_ssts.iter().map(|m| m.sst_id).collect();
        let mut new_manifest = self.manifest.clone();
        new_manifest.levels[job.source_level].retain(|m| !obsolete_ids.contains(&m.sst_id));
        new_manifest.levels[job.target_level].retain(|m| !obsolete_ids.contains(&m.sst_id));
        for (meta, _) in &new_ssts {
            new_manifest.levels[job.target_level].push(meta.clone());
        }
        new_manifest.levels[job.target_level].sort_by(|a, b| a.min_key.cmp(&b.min_key));
        new_manifest.next_sst_id = next_id;
        new_manifest.manifest_gen += 1;

        Ok(CompactionResult {
            new_ssts,
            obsolete_ssts: job.input_ssts.clone(),
            new_manifest,
        })
    }

    /// Commit a compaction whose new SSTables are durable and whose manifest
    /// CAS has succeeded. Replaces `self.manifest`, evicts obsolete SSTs from
    /// the block and metadata caches, and invalidates any in-flight scan.
    pub fn commit_compaction(&mut self, new_manifest: LsmManifest, obsolete_ssts: &[SstMeta]) {
        self.manifest = new_manifest;
        for meta in obsolete_ssts {
            self.block_cache.evict_sst(meta.sst_id);
            self.meta_cache.remove(&meta.sst_id);
        }
        self.scan_state = None;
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

fn range_of(ssts: &[SstMeta]) -> Option<(Vec<u8>, Vec<u8>)> {
    let first = ssts.first()?;
    let mut min_k = first.min_key.as_slice();
    let mut max_k = first.max_key.as_slice();
    for meta in ssts.iter().skip(1) {
        if meta.min_key.as_slice() < min_k {
            min_k = meta.min_key.as_slice();
        }
        if meta.max_key.as_slice() > max_k {
            max_k = meta.max_key.as_slice();
        }
    }
    Some((min_k.to_vec(), max_k.to_vec()))
}

fn decode_all_entries(bytes: &[u8]) -> Result<Vec<(Vec<u8>, ValueEntry)>, LsmError> {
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
    let mut out = Vec::with_capacity(footer.num_entries.min(100_000) as usize);
    for entry in index.entries() {
        let b_start = entry.offset as usize;
        let b_end = b_start
            .checked_add(entry.len as usize)
            .ok_or(LsmError::Sst(SstError::Truncated))?;
        if b_end > footer_start {
            return Err(LsmError::Sst(SstError::Truncated));
        }
        let block = SstBlock::decode(&bytes[b_start..b_end])?;
        out.extend_from_slice(block.entries());
    }
    Ok(out)
}
