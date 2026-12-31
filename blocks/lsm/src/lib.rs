//! Sans-IO LSM storage engine (`morze-lsm`) for immutable `snode` chunks,
//! `cnode` manifest CAS, and `reactor` stackful fibers.

#![deny(unsafe_code)]
#![deny(unused_must_use)]

pub mod bloom;
pub mod cache;
pub mod codec;
pub mod column_codec;
pub mod compaction;
pub mod cursor;
pub mod manifest;
pub mod scan;
pub mod sstable;

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fmt;
use std::sync::Arc;

pub use bloom::{BloomError, BloomFilter, DEFAULT_BITS_PER_KEY};
pub use cache::{
    BlockCache, BlockKey, ByteMetaCache, LaneBlockCache, SharedBlockCache, SharedBlockKey,
};
#[allow(unused_imports)]
pub(crate) use codec::{push_u32_len, try_with_cap_capped};
pub use compaction::{CompactionJob, CompactionResult};
pub use column_codec::{
    decode_column, decode_column_value, dense_index, encode_column, is_present, null_bitmap_len,
    BytesEncoding, ColumnType, ColumnValue, FloatEncoding, IntEncoding, NullMode,
    OwnedColumnValue, RowCodec, TableSchema, MAX_BLOCK_ROWS, MAX_DICT_ENTRIES, MAX_SCHEMA_COLUMNS,
};
pub use cursor::{CursorEntryRef, CursorStep, CursorStepRef, LsmCursor, MAX_CURSOR_SEEN_BLOCKS};
pub use manifest::{
    LsmManifest, ManifestError, SplitManifestResult, SstMeta, MANIFEST_MAGIC, MANIFEST_VERSION,
    MAX_CFS, MAX_KEY_BYTES, MAX_LEVELS, MAX_SSTS_PER_LEVEL,
};
pub use sstable::{
    find_shortest_separator, next_prefix, BlockKind, CompressionCodec, IndexEntry, SstBlock,
    SstBlockIter, SstBuildResult, SstBuilder, SstError, SstFooter, SstIndex, ValueEntry,
    ValueEntryRef, DEFAULT_BLOCK_SIZE, RESTART_INTERVAL, SST_FOOTER_SIZE, SST_MAGIC, SST_VERSION,
};

use cursor::CursorSstSnapshot;
use scan::ScanState;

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
    /// Optional byte budget for the S3-FIFO [`BlockCache`] (`0` = count-bounded only).
    pub max_cached_bytes: usize,
    /// Byte budget for the level-aware metadata cache (Bloom + index).
    pub max_meta_cache_bytes: usize,
    /// Bloom filter bits per key for newly built SSTables.
    pub bits_per_key: usize,
    /// Tombstone ratio (`tombstone_count / num_entries`) that triggers SST compaction.
    pub tombstone_compaction_ratio: f64,
    /// Estimated dead fraction outside `[clamp_low, clamp_high)` that triggers rewriting a shared SST.
    pub clamped_waste_threshold: f64,
    /// Optional per-level storage pool IDs (`L0-L1` hot NVMe -> `L2+` cold EC/ULRC).
    pub level_pool_ids: Vec<u32>,
    /// Optional per-level compression codecs (defaults to [`CompressionCodec::Lz4`]).
    pub level_compression: Vec<CompressionCodec>,
    /// Optional default compression codec for L2+ levels when not overridden by
    /// `level_compression` (defaults to `None`, which uses [`CompressionCodec::Lz4`]).
    pub l2_compression: Option<CompressionCodec>,
    /// Number of L0 SSTables at which [`LsmEngine::is_l0_backpressured`] returns `true`.
    pub l0_backpressure_threshold: usize,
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
            max_cached_bytes: 0,
            max_meta_cache_bytes: 64 * 1024 * 1024,
            bits_per_key: DEFAULT_BITS_PER_KEY,
            tombstone_compaction_ratio: 0.25,
            clamped_waste_threshold: 0.50,
            level_pool_ids: Vec::new(),
            level_compression: Vec::new(),
            l2_compression: None,
            l0_backpressure_threshold: 8,
        }
    }
}

impl LsmConfig {
    /// Return the configured storage `pool_id` for `level` (default `0`).
    #[inline]
    pub fn pool_id_for_level(&self, level: usize) -> u32 {
        self.level_pool_ids.get(level).copied().unwrap_or(0)
    }

    /// Return the configured [`CompressionCodec`] for `level` (default `Lz4`, or
    /// `l2_compression` for `level >= 2` when not overridden in `level_compression`).
    #[inline]
    pub fn compression_for_level(&self, level: usize) -> CompressionCodec {
        if let Some(codec) = self.level_compression.get(level).copied() {
            codec
        } else if level >= 2 {
            self.l2_compression.unwrap_or(CompressionCodec::Lz4)
        } else {
            CompressionCodec::Lz4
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
    /// Cursor observed a repeated `NeedBlock` for the same block without forward progress.
    BlockCycle {
        /// SSTable identifier.
        sst_id: u64,
        /// Full 128-bit chunk identifier.
        chunk_id: u128,
        /// Byte offset of the repeating data block.
        offset: u64,
    },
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
            LsmError::BlockCycle {
                sst_id,
                chunk_id,
                offset,
            } => {
                write!(
                    f,
                    "cursor NeedBlock cycle on sst {} (chunk {:#x}) at offset {}",
                    sst_id, chunk_id, offset
                )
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

#[derive(Debug, Clone)]
pub(crate) struct MemTable {
    pub(crate) entries: BTreeMap<Vec<u8>, ValueEntry>,
    pub(crate) max_lsn: u64,
    pub(crate) mem_bytes: usize,
}

#[derive(Debug, Default)]
struct CfMemTables {
    active: BTreeMap<Vec<u8>, ValueEntry>,
    active_max_lsn: u64,
    active_mem_bytes: usize,
    frozen: VecDeque<MemTable>,
    frozen_mem_bytes: usize,
}

pub(crate) struct CachedSstMeta {
    pub(crate) index: SstIndex,
    pub(crate) bloom: BloomFilter,
}

/// Sans-IO LSM storage engine managing MemTables, column families, SSTable metadata/block
/// caches, point lookups, bidirectional cursors, prefix scans, flushes, and leveled compaction.
pub struct LsmEngine {
    pub(crate) config: LsmConfig,
    pub(crate) manifest: LsmManifest,
    pub(crate) active_memtable: BTreeMap<Vec<u8>, ValueEntry>,
    active_max_lsn: u64,
    active_mem_bytes: usize,
    pub(crate) frozen_memtables: VecDeque<MemTable>,
    frozen_mem_bytes: usize,
    extra_cf_memtables: BTreeMap<u32, CfMemTables>,
    pub(crate) pending_cf_drops: BTreeSet<u32>,
    pub(crate) block_cache: BlockCache,
    pub(crate) shared_block_cache: Option<LaneBlockCache>,
    pub(crate) meta_cache: ByteMetaCache<CachedSstMeta>,
    pub(crate) cursor_sst_snapshots: HashMap<u32, (u64, Arc<CursorSstSnapshot>)>,
    pub(crate) scan_state: Option<ScanState>,
    pub(crate) cf_row_codecs: BTreeMap<u32, Arc<dyn RowCodec>>,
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
        let cache_bytes = config.max_cached_bytes;
        let meta_bytes = config.max_meta_cache_bytes.max(1);
        Self {
            config,
            manifest,
            active_memtable: BTreeMap::new(),
            active_max_lsn: 0,
            active_mem_bytes: 0,
            frozen_memtables: VecDeque::new(),
            frozen_mem_bytes: 0,
            extra_cf_memtables: BTreeMap::new(),
            pending_cf_drops: BTreeSet::new(),
            block_cache: BlockCache::with_limits(cache_cap, cache_bytes),
            shared_block_cache: None,
            meta_cache: ByteMetaCache::new(meta_bytes, 1),
            cursor_sst_snapshots: HashMap::new(),
            scan_state: None,
            cf_row_codecs: BTreeMap::new(),
        }
    }

    /// Register a [`RowCodec`] for `cf_id` so flushed and compacted SSTables encode
    /// matching data blocks in [`BlockKind::ColumnarPax`] layout.
    pub fn register_cf_row_codec(&mut self, cf_id: u32, codec: Arc<dyn RowCodec>) {
        self.cf_row_codecs.insert(cf_id, codec);
    }

    /// Remove all registered column-family [`RowCodec`] instances.
    pub fn clear_cf_row_codecs(&mut self) {
        self.cf_row_codecs.clear();
    }

    /// Return the registered [`RowCodec`] for `cf_id`, if any.
    pub fn cf_row_codec(&self, cf_id: u32) -> Option<Arc<dyn RowCodec>> {
        self.cf_row_codecs.get(&cf_id).cloned()
    }

    /// Open an engine sharing a lane-local [`LaneBlockCache`] keyed by
    /// `(chunk_id_128, block_offset)`.
    pub fn open_with_shared_cache(
        config: LsmConfig,
        manifest: LsmManifest,
        cache: LaneBlockCache,
    ) -> Self {
        let mut engine = Self::open(config, manifest);
        engine.shared_block_cache = Some(cache);
        engine
    }

    /// Attach or replace the lane-local [`LaneBlockCache`].
    pub fn set_shared_block_cache(&mut self, cache: LaneBlockCache) {
        self.shared_block_cache = Some(cache);
    }

    /// Borrow the attached [`LaneBlockCache`], if any.
    pub fn shared_block_cache(&self) -> Option<&LaneBlockCache> {
        self.shared_block_cache.as_ref()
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

    pub(crate) fn get_block_arc(
        &mut self,
        chunk_id: u128,
        sst_id: u64,
        offset: u64,
    ) -> Option<Arc<SstBlock>> {
        if let Some(ref sc) = self.shared_block_cache {
            sc.with_cache_mut(|c| c.get_arc((chunk_id, offset)))
        } else {
            self.block_cache.get_arc((sst_id, offset))
        }
    }

    /// Current estimated byte usage of the level-aware metadata cache.
    pub fn meta_cache_bytes(&self) -> usize {
        self.meta_cache.current_bytes()
    }

    /// Number of entries currently cached in the level-aware metadata cache.
    pub fn meta_cache_len(&self) -> usize {
        self.meta_cache.len()
    }

    /// Total evictions from the level-aware metadata cache.
    pub fn meta_cache_evictions(&self) -> u64 {
        self.meta_cache.evictions()
    }

    pub(crate) fn cached_meta_arc(&mut self, sst_id: u64) -> Option<Arc<CachedSstMeta>> {
        self.meta_cache.get_arc(sst_id)
    }

    /// Return `true` if L0 SST count for `cf_id` has reached `config.l0_backpressure_threshold`.
    pub fn is_l0_backpressured(&self, cf_id: u32) -> bool {
        if self.config.l0_backpressure_threshold == 0 {
            return false;
        }
        self.manifest
            .cf_levels(cf_id)
            .and_then(|levels| levels.first())
            .is_some_and(|l0| l0.len() >= self.config.l0_backpressure_threshold)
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
    pub fn cursor(&mut self) -> LsmCursor<'_> {
        self.cursor_cf(0)
    }

    /// Create a bidirectional sans-IO cursor over `cf_id`.
    pub fn cursor_cf(&mut self, cf_id: u32) -> LsmCursor<'_> {
        LsmCursor::new(self, cf_id)
    }

    pub(crate) fn cursor_sst_snapshot(&mut self, cf_id: u32) -> Arc<CursorSstSnapshot> {
        let gen = self.manifest.manifest_gen;
        if let Some((cached_gen, snap)) = self.cursor_sst_snapshots.get(&cf_id) {
            if *cached_gen == gen {
                return Arc::clone(snap);
            }
        }
        let mut l0 = Vec::new();
        let mut l1_plus = Vec::new();
        if let Some(levels) = self.manifest.cf_levels(cf_id) {
            if let Some(raw_l0) = levels.first() {
                l0 = raw_l0.clone();
                l0.sort_by_key(|a| Reverse(a.sst_id));
            }
            for level in levels.iter().skip(1) {
                let mut sorted = level.clone();
                sorted.sort_by(|a, b| a.min_key.cmp(&b.min_key));
                l1_plus.push(sorted);
            }
        }
        let arc = Arc::new(CursorSstSnapshot { l0, levels: l1_plus });
        self.cursor_sst_snapshots.insert(cf_id, (gen, Arc::clone(&arc)));
        arc
    }

    /// Number of entries currently in the active MemTable for CF `0`.
    pub fn active_memtable_len(&self) -> usize {
        self.active_memtable.len()
    }

    /// Number of frozen MemTables awaiting flush for CF `0`.
    pub fn frozen_memtable_count(&self) -> usize {
        self.frozen_memtables.len()
    }

    /// Number of frozen MemTables awaiting flush for `cf_id`.
    pub fn frozen_memtable_count_cf(&self, cf_id: u32) -> usize {
        if cf_id == 0 {
            self.frozen_memtables.len()
        } else {
            self.extra_cf_memtables
                .get(&cf_id)
                .map(|cf| cf.frozen.len())
                .unwrap_or(0)
        }
    }

    /// Total live key+value bytes across active and frozen MemTables for `cf_id`.
    #[inline]
    pub fn memtable_bytes(&self, cf_id: u32) -> usize {
        if cf_id == 0 {
            self.active_mem_bytes.saturating_add(self.frozen_mem_bytes)
        } else {
            self.extra_cf_memtables
                .get(&cf_id)
                .map(|m| m.active_mem_bytes.saturating_add(m.frozen_mem_bytes))
                .unwrap_or(0)
        }
    }

    /// Live key+value bytes in the active MemTable for `cf_id`.
    #[inline]
    pub fn active_memtable_bytes(&self, cf_id: u32) -> usize {
        if cf_id == 0 {
            self.active_mem_bytes
        } else {
            self.extra_cf_memtables
                .get(&cf_id)
                .map(|m| m.active_mem_bytes)
                .unwrap_or(0)
        }
    }

    /// Return the set of column families dropped locally awaiting manifest commit.
    pub fn pending_drops(&self) -> &BTreeSet<u32> {
        &self.pending_cf_drops
    }

    /// Clear a column family from the pending-drop set once its drop is committed.
    pub fn clear_pending_drop(&mut self, cf_id: u32) {
        self.pending_cf_drops.remove(&cf_id);
    }

    /// Replace the engine's manifest while preserving live active/frozen MemTables
    /// and any uncommitted local column-family drops.
    pub fn replace_manifest_preserve_memtables(&mut self, mut new_manifest: LsmManifest) {
        if new_manifest.levels.len() < self.config.num_levels {
            new_manifest
                .levels
                .resize_with(self.config.num_levels, Vec::new);
        }
        for levels in new_manifest.extra_cfs.values_mut() {
            if levels.len() < self.config.num_levels {
                levels.resize_with(self.config.num_levels, Vec::new);
            }
        }
        let drops: Vec<u32> = self.pending_cf_drops.iter().copied().collect();
        for cf_id in drops {
            new_manifest.drop_cf(cf_id);
        }

        let mut live_ssts: HashMap<u64, (u128, u64)> = HashMap::new();
        for m in new_manifest.iter_all_ssts() {
            live_ssts.insert(m.sst_id, (m.chunk_id_128(), m.size_bytes));
        }

        let mut stale: Vec<(u64, u128)> = Vec::new();
        for m in self.manifest.iter_all_ssts() {
            if live_ssts.get(&m.sst_id) != Some(&(m.chunk_id_128(), m.size_bytes)) {
                stale.push((m.sst_id, m.chunk_id_128()));
            }
        }

        for (sst_id, chunk_id) in stale {
            if let Some(ref sc) = self.shared_block_cache {
                sc.with_cache_mut(|c| c.evict_chunk(chunk_id));
            } else {
                self.block_cache.evict_sst(sst_id);
            }
            self.meta_cache.remove(sst_id);
        }
        self.meta_cache.compact_queues();
        self.manifest = new_manifest;
        self.cursor_sst_snapshots.clear();
        self.scan_state = None;
    }

    /// Insert or overwrite a key in CF `0`'s active MemTable.
    pub fn put(&mut self, key: Vec<u8>, val: Vec<u8>, lsn: u64) {
        self.put_cf(0, key, val, lsn);
    }

    /// Insert or overwrite a key in `cf_id`'s active MemTable.
    pub fn put_cf(&mut self, cf_id: u32, key: Vec<u8>, val: Vec<u8>, lsn: u64) {
        self.pending_cf_drops.remove(&cf_id);
        let entry = ValueEntry::Put(val);
        let key_len = key.len();
        let new_bytes = entry_mem_bytes(key_len, &entry);
        if cf_id == 0 {
            if let Some(old) = self.active_memtable.insert(key, entry) {
                self.active_mem_bytes = self
                    .active_mem_bytes
                    .saturating_sub(entry_mem_bytes(key_len, &old));
            }
            self.active_mem_bytes = self.active_mem_bytes.saturating_add(new_bytes);
            if lsn > self.active_max_lsn {
                self.active_max_lsn = lsn;
            }
            self.scan_state = None;
        } else {
            let cf = self.extra_cf_memtables.entry(cf_id).or_default();
            if let Some(old) = cf.active.insert(key, entry) {
                cf.active_mem_bytes = cf
                    .active_mem_bytes
                    .saturating_sub(entry_mem_bytes(key_len, &old));
            }
            cf.active_mem_bytes = cf.active_mem_bytes.saturating_add(new_bytes);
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
        self.pending_cf_drops.remove(&cf_id);
        let key_len = key.len();
        let new_bytes = entry_mem_bytes(key_len, &ValueEntry::Tombstone);
        if cf_id == 0 {
            if let Some(old) = self.active_memtable.insert(key, ValueEntry::Tombstone) {
                self.active_mem_bytes = self
                    .active_mem_bytes
                    .saturating_sub(entry_mem_bytes(key_len, &old));
            }
            self.active_mem_bytes = self.active_mem_bytes.saturating_add(new_bytes);
            if lsn > self.active_max_lsn {
                self.active_max_lsn = lsn;
            }
            self.scan_state = None;
        } else {
            let cf = self.extra_cf_memtables.entry(cf_id).or_default();
            if let Some(old) = cf.active.insert(key, ValueEntry::Tombstone) {
                cf.active_mem_bytes = cf
                    .active_mem_bytes
                    .saturating_sub(entry_mem_bytes(key_len, &old));
            }
            cf.active_mem_bytes = cf.active_mem_bytes.saturating_add(new_bytes);
            if lsn > cf.active_max_lsn {
                cf.active_max_lsn = lsn;
            }
        }
    }

    /// Move all non-empty active MemTables into their frozen queues.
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
            let mem_bytes = std::mem::take(&mut self.active_mem_bytes);
            self.frozen_mem_bytes = self.frozen_mem_bytes.saturating_add(mem_bytes);
            self.frozen_memtables.push_back(MemTable {
                entries,
                max_lsn,
                mem_bytes,
            });
            self.scan_state = None;
        } else if let Some(cf) = self.extra_cf_memtables.get_mut(&cf_id) {
            if cf.active.is_empty() {
                return;
            }
            let entries = std::mem::take(&mut cf.active);
            let max_lsn = std::mem::take(&mut cf.active_max_lsn);
            let mem_bytes = std::mem::take(&mut cf.active_mem_bytes);
            cf.frozen_mem_bytes = cf.frozen_mem_bytes.saturating_add(mem_bytes);
            cf.frozen.push_back(MemTable {
                entries,
                max_lsn,
                mem_bytes,
            });
        }
    }

    /// Highest LSN in the oldest frozen MemTable for CF `0`, if one exists.
    pub fn oldest_frozen_lsn(&self) -> Option<u64> {
        self.oldest_frozen_lsn_cf(0)
    }

    /// Highest LSN in the oldest frozen MemTable for `cf_id`, if one exists.
    pub fn oldest_frozen_lsn_cf(&self, cf_id: u32) -> Option<u64> {
        if cf_id == 0 {
            self.frozen_memtables.front().map(|m| m.max_lsn)
        } else {
            self.extra_cf_memtables
                .get(&cf_id)
                .and_then(|cf| cf.frozen.front().map(|m| m.max_lsn))
        }
    }

    /// Build an L0 SSTable from CF `0`'s oldest frozen MemTable without committing it.
    pub fn build_l0_sst(&mut self, chunk_id: u64) -> Option<(SstMeta, Vec<u8>)> {
        self.build_l0_sst_cf(0, chunk_id, 0)
    }

    /// Build an L0 SSTable from `cf_id`'s oldest frozen MemTable without committing it.
    ///
    /// Uses [`SstBuilder::add_borrowed`] to avoid cloning keys and values.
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
        let mut builder = SstBuilder::with_options(
            self.config.block_size,
            self.config.bits_per_key,
            self.config.compression_for_level(0),
        )
        .with_row_codec(self.cf_row_codec(cf_id));
        for (k, v) in &frozen.entries {
            builder
                .add_borrowed(k.as_slice(), v.as_ref())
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
            pool_id: self.config.pool_id_for_level(0),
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
            if let Some(popped) = self.frozen_memtables.pop_front() {
                self.frozen_mem_bytes = self.frozen_mem_bytes.saturating_sub(popped.mem_bytes);
            }
            self.scan_state = None;
        } else if let Some(cf) = self.extra_cf_memtables.get_mut(&cf_id) {
            if let Some(popped) = cf.frozen.pop_front() {
                cf.frozen_mem_bytes = cf.frozen_mem_bytes.saturating_sub(popped.mem_bytes);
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
        self.cursor_sst_snapshots.remove(&cf_id);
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
        let est_bytes = index.estimated_bytes() + bloom.encoded_len();
        self.meta_cache
            .insert(sst_id, meta.level, est_bytes, CachedSstMeta { index, bloom });
        self.meta_cache.compact_queues();
        Ok(())
    }

    /// Feed a raw data block loaded for `(sst_id, offset)` and verify its CRC32.
    pub fn on_block_loaded(
        &mut self,
        sst_id: u64,
        offset: u64,
        bytes: &[u8],
    ) -> Result<(), LsmError> {
        let meta = self
            .manifest
            .find_sst(sst_id)
            .ok_or(LsmError::UnknownSst(sst_id))?;
        let chunk_id = meta.chunk_id_128();
        let codec_opt = if self.cf_row_codecs.is_empty() {
            None
        } else {
            self.find_cf_for_sst(sst_id)
                .and_then(|cf_id| self.cf_row_codecs.get(&cf_id).cloned())
        };
        let block = if let Some(cached_meta) = self.meta_cache.get_arc(sst_id) {
            SstBlock::decode_with_codec_and_schemas(
                bytes,
                codec_opt,
                cached_meta.index.schemas(),
            )?
        } else {
            match codec_opt {
                Some(codec) => SstBlock::decode_with_codec(bytes, codec)?,
                None => SstBlock::decode(bytes)?,
            }
        };
        if let Some(ref sc) = self.shared_block_cache {
            sc.with_cache_mut(|c| c.insert((chunk_id, offset), block));
        } else {
            self.block_cache.insert((sst_id, offset), block);
        }
        Ok(())
    }

    fn find_cf_for_sst(&self, sst_id: u64) -> Option<u32> {
        if self
            .manifest
            .levels
            .iter()
            .any(|lvl| lvl.iter().any(|m| m.sst_id == sst_id))
        {
            return Some(0);
        }
        for (&cf_id, levels) in &self.manifest.extra_cfs {
            if levels
                .iter()
                .any(|lvl| lvl.iter().any(|m| m.sst_id == sst_id))
            {
                return Some(cf_id);
            }
        }
        None
    }

    /// Perform a sans-IO point lookup for `key` in CF `0`.
    pub fn get(&mut self, key: &[u8]) -> LsmGet {
        self.get_cf(0, key)
    }

    /// Perform a sans-IO point lookup for `key` in `cf_id`, respecting `[clamp_low, clamp_high)`.
    pub fn get_cf(&mut self, cf_id: u32, key: &[u8]) -> LsmGet {
        if let Some(active) = if cf_id == 0 {
            Some(&self.active_memtable)
        } else {
            self.extra_cf_memtables.get(&cf_id).map(|m| &m.active)
        } {
            if let Some(entry) = active.get(key) {
                return LsmGet::Hit(entry_to_opt(entry));
            }
        }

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

        let mut key_buf = Vec::new();
        let mut val_buf = Vec::new();

        if let Some(l0) = levels.first() {
            for meta in l0.iter().rev().filter(|m| m.overlaps_key(key)) {
                match lookup_in_sst(
                    &mut self.meta_cache,
                    &mut self.block_cache,
                    self.shared_block_cache.as_ref(),
                    meta,
                    key,
                    &mut key_buf,
                    &mut val_buf,
                ) {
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

        for level in levels.iter().skip(1) {
            let idx = level.partition_point(|m| m.max_key.as_slice() < key);
            if let Some(meta) = level.get(idx) {
                if !meta.overlaps_key(key) {
                    continue;
                }
                match lookup_in_sst(
                    &mut self.meta_cache,
                    &mut self.block_cache,
                    self.shared_block_cache.as_ref(),
                    meta,
                    key,
                    &mut key_buf,
                    &mut val_buf,
                ) {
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

    /// Drop a column family's memtables, manifest SST entries, and cached blocks/meta.
    pub fn drop_cf(&mut self, cf_id: u32) -> Vec<SstMeta> {
        if cf_id == 0 {
            self.active_memtable.clear();
            self.active_max_lsn = 0;
            self.active_mem_bytes = 0;
            self.frozen_memtables.clear();
            self.frozen_mem_bytes = 0;
            self.scan_state = None;
        } else {
            self.extra_cf_memtables.remove(&cf_id);
        }
        self.pending_cf_drops.insert(cf_id);
        let removed = self.manifest.drop_cf(cf_id);
        for meta in &removed {
            if let Some(ref sc) = self.shared_block_cache {
                let chunk_id = meta.chunk_id_128();
                sc.with_cache_mut(|c| c.evict_chunk(chunk_id));
            } else {
                self.block_cache.evict_sst(meta.sst_id);
            }
            self.meta_cache.remove(meta.sst_id);
        }
        self.meta_cache.compact_queues();
        self.cursor_sst_snapshots.remove(&cf_id);
        removed
    }
}

enum SstLookup {
    Miss,
    Hit(Option<Vec<u8>>),
    NeedMeta { offset: u64, len: u32 },
    NeedBlock { offset: u64, len: u32 },
}

fn lookup_in_sst(
    meta_cache: &mut ByteMetaCache<CachedSstMeta>,
    block_cache: &mut BlockCache,
    shared_block_cache: Option<&LaneBlockCache>,
    meta: &SstMeta,
    key: &[u8],
    key_buf: &mut Vec<u8>,
    val_buf: &mut Vec<u8>,
) -> SstLookup {
    let Some(cached_meta) = meta_cache.get_arc(meta.sst_id) else {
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
    let block_opt = if let Some(sc) = shared_block_cache {
        sc.with_cache_mut(|c| c.get_arc((meta.chunk_id_128(), block_off)))
    } else {
        block_cache.get_arc((meta.sst_id, block_off))
    };
    let Some(block) = block_opt else {
        return SstLookup::NeedBlock {
            offset: block_off,
            len: block_len,
        };
    };
    match block.get_into_buf(key, key_buf, val_buf) {
        Some(true) => SstLookup::Hit(Some(std::mem::take(val_buf))),
        Some(false) => SstLookup::Hit(None),
        None => SstLookup::Miss,
    }
}

#[inline]
fn entry_mem_bytes(key_len: usize, entry: &ValueEntry) -> usize {
    match entry {
        ValueEntry::Put(val) => key_len.saturating_add(val.len()),
        ValueEntry::Tombstone => key_len,
    }
}

#[inline]
fn entry_to_opt(entry: &ValueEntry) -> Option<Vec<u8>> {
    match entry {
        ValueEntry::Put(val) => Some(val.clone()),
        ValueEntry::Tombstone => None,
    }
}
