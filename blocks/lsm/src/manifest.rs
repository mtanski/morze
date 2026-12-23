//! Compact binary manifest encoding for LSM levels, column families, and SST metadata.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use crc32fast::Hasher as Crc32Hasher;

use crate::sstable::next_prefix;

/// Magic bytes identifying a serialized `LsmManifest`.
pub const MANIFEST_MAGIC: [u8; 4] = *b"MZMF";

/// Current manifest wire version.
pub const MANIFEST_VERSION: u16 = 2;

/// Maximum key byte length accepted when decoding a manifest.
pub const MAX_KEY_BYTES: usize = 64 * 1024;

/// Maximum number of column families accepted when decoding a manifest.
pub const MAX_CFS: usize = 1024;

/// Maximum number of levels per column family accepted when decoding a manifest.
pub const MAX_LEVELS: usize = 64;

/// Maximum number of SSTables per level accepted when decoding a manifest.
pub const MAX_SSTS_PER_LEVEL: usize = 65_536;

/// Errors returned when decoding or splitting an `LsmManifest`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManifestError {
    /// Magic bytes did not match `MZMF`.
    InvalidMagic,
    /// Manifest format version is unsupported.
    UnsupportedVersion(u16),
    /// Buffer ended unexpectedly.
    Truncated,
    /// CRC32 mismatch.
    ChecksumMismatch {
        /// Stored checksum.
        expected: u32,
        /// Recomputed checksum.
        actual: u32,
    },
    /// Malformed field or trailing bytes.
    InvalidEncoding(&'static str),
}

impl fmt::Display for ManifestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ManifestError::InvalidMagic => write!(f, "invalid manifest magic"),
            ManifestError::UnsupportedVersion(v) => write!(f, "unsupported manifest version: {}", v),
            ManifestError::Truncated => write!(f, "manifest data truncated"),
            ManifestError::ChecksumMismatch { expected, actual } => {
                write!(
                    f,
                    "manifest CRC32 mismatch: expected {:#010x}, actual {:#010x}",
                    expected, actual
                )
            }
            ManifestError::InvalidEncoding(msg) => write!(f, "invalid manifest encoding: {}", msg),
        }
    }
}

impl std::error::Error for ManifestError {}

/// Metadata describing a single immutable SSTable stored in an `snode` chunk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SstMeta {
    /// Monotonically increasing unique SSTable identifier.
    pub sst_id: u64,
    /// Lower 64 bits of the immutable `snode` chunk hosting this SSTable.
    pub chunk_id: u64,
    /// LSM level index (`0` = L0, `1` = L1, ...).
    pub level: u32,
    /// Total byte size of the SSTable image.
    pub size_bytes: u64,
    /// Smallest key contained in this SSTable.
    pub min_key: Vec<u8>,
    /// Largest key contained in this SSTable.
    pub max_key: Vec<u8>,
    /// Number of entries (puts + tombstones).
    pub num_entries: u64,
    /// Byte offset of the 64-byte `MZST` footer.
    pub footer_off: u64,
    /// Byte offset of the index block.
    pub index_off: u64,
    /// Byte length of the index block.
    pub index_len: u32,
    /// Byte offset of the Bloom filter block.
    pub bloom_off: u64,
    /// Byte length of the Bloom filter block.
    pub bloom_len: u32,
    /// Upper 64 bits of the immutable `snode` chunk identifier (v2).
    pub chunk_id_hi: u64,
    /// Optional inclusive lower key bound applied during shard splits (v2).
    pub clamp_low: Option<Vec<u8>>,
    /// Optional exclusive upper key bound applied during shard splits (v2).
    pub clamp_high: Option<Vec<u8>>,
    /// True when this SSTable is shared between split siblings (v2).
    pub shared: bool,
    /// Number of tombstone entries contained in this SSTable (v2).
    pub tombstone_count: u64,
    /// Storage pool identifier for per-level media tiering (default `0`).
    pub pool_id: u32,
}

impl SstMeta {
    /// Combine `chunk_id_hi` and `chunk_id` into a full 128-bit chunk identifier.
    #[inline]
    pub fn chunk_id_128(&self) -> u128 {
        ((self.chunk_id_hi as u128) << 64) | (self.chunk_id as u128)
    }

    /// Return `true` if `key` satisfies `[clamp_low, clamp_high)`.
    #[inline]
    pub fn is_in_bounds(&self, key: &[u8]) -> bool {
        if let Some(lo) = self.clamp_low.as_deref() {
            if key < lo {
                return false;
            }
        }
        if let Some(hi) = self.clamp_high.as_deref() {
            if key >= hi {
                return false;
            }
        }
        true
    }

    /// Ratio of tombstones to total entries in this SSTable.
    #[inline]
    pub fn tombstone_ratio(&self) -> f64 {
        self.tombstone_count as f64 / self.num_entries.max(1) as f64
    }

    /// Effective inclusive minimum key respecting `clamp_low`.
    #[inline]
    pub fn effective_min(&self) -> &[u8] {
        match self.clamp_low.as_deref() {
            Some(lo) if lo > self.min_key.as_slice() => lo,
            _ => self.min_key.as_slice(),
        }
    }

    /// Effective upper bound `(key, is_exclusive)` respecting `clamp_high`.
    #[inline]
    pub fn effective_max(&self) -> (&[u8], bool) {
        match self.clamp_high.as_deref() {
            Some(hi) if hi <= self.max_key.as_slice() => (hi, true),
            _ => (self.max_key.as_slice(), false),
        }
    }

    /// Return `true` if the effective clamped range is empty.
    #[inline]
    pub fn is_empty_effective_range(&self) -> bool {
        let eff_min = self.effective_min();
        if eff_min > self.max_key.as_slice() {
            return true;
        }
        if let Some(hi) = self.clamp_high.as_deref() {
            if eff_min >= hi || self.min_key.as_slice() >= hi {
                return true;
            }
        }
        false
    }

    /// Return `true` if `key` lies within `[min_key, max_key]` and `[clamp_low, clamp_high)`.
    pub fn overlaps_key(&self, key: &[u8]) -> bool {
        self.is_in_bounds(key)
            && key >= self.min_key.as_slice()
            && key <= self.max_key.as_slice()
    }

    /// Return `true` if the effective clamped key range intersects `[other_min, other_max]`.
    pub fn overlaps_range(&self, other_min: &[u8], other_max: &[u8]) -> bool {
        self.overlaps_range_bound(other_min, other_max, false)
    }

    /// Return `true` if the effective clamped range intersects `[other_min, other_max]`
    /// (or `[other_min, other_max)` when `other_max_exclusive` is `true`).
    pub fn overlaps_range_bound(
        &self,
        other_min: &[u8],
        other_max: &[u8],
        other_max_exclusive: bool,
    ) -> bool {
        if self.is_empty_effective_range() {
            return false;
        }
        if other_max_exclusive && other_min >= other_max {
            return false;
        }
        if !other_max_exclusive && other_min > other_max {
            return false;
        }
        let eff_min = self.effective_min();
        if other_max_exclusive {
            if eff_min >= other_max {
                return false;
            }
        } else if eff_min > other_max {
            return false;
        }
        let (eff_max, eff_max_excl) = self.effective_max();
        if eff_max_excl {
            if other_min >= eff_max {
                return false;
            }
        } else if other_min > eff_max {
            return false;
        }
        true
    }

    /// Return `true` if the effective clamped key range intersects `other`'s effective range.
    pub fn overlaps_meta(&self, other: &SstMeta) -> bool {
        if other.is_empty_effective_range() {
            return false;
        }
        let (other_max, other_max_excl) = other.effective_max();
        self.overlaps_range_bound(other.effective_min(), other_max, other_max_excl)
    }

    /// Return `true` if any key starting with `prefix` could lie within the effective range.
    pub fn overlaps_prefix(&self, prefix: &[u8]) -> bool {
        if self.is_empty_effective_range() {
            return false;
        }
        if self.max_key.as_slice() < prefix {
            return false;
        }
        if let Some(hi) = self.clamp_high.as_deref() {
            if prefix >= hi {
                return false;
            }
        }
        if let Some(upper) = next_prefix(prefix) {
            if self.effective_min() >= upper.as_slice() {
                return false;
            }
        }
        true
    }

    /// Combined `(offset, len)` byte span covering both the index block and Bloom filter.
    pub fn meta_region(&self) -> (u64, u32) {
        self.try_meta_region().expect("meta region exceeds u32::MAX")
    }

    /// Checked variant of [`Self::meta_region`] that returns an error instead
    /// of truncating if the combined span exceeds `u32::MAX`.
    pub fn try_meta_region(&self) -> Result<(u64, u32), ManifestError> {
        let start = self.index_off.min(self.bloom_off);
        let end_index = self.index_off.saturating_add(self.index_len as u64);
        let end_bloom = self.bloom_off.saturating_add(self.bloom_len as u64);
        let end = end_index.max(end_bloom);
        let len = u32::try_from(end.saturating_sub(start))
            .map_err(|_| ManifestError::InvalidEncoding("meta region exceeds u32::MAX"))?;
        Ok((start, len))
    }

    fn encode_into(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.sst_id.to_le_bytes());
        out.extend_from_slice(&self.chunk_id.to_le_bytes());
        out.extend_from_slice(&self.level.to_le_bytes());
        out.extend_from_slice(&self.size_bytes.to_le_bytes());
        out.extend_from_slice(&(self.min_key.len() as u32).to_le_bytes());
        out.extend_from_slice(&self.min_key);
        out.extend_from_slice(&(self.max_key.len() as u32).to_le_bytes());
        out.extend_from_slice(&self.max_key);
        out.extend_from_slice(&self.num_entries.to_le_bytes());
        out.extend_from_slice(&self.footer_off.to_le_bytes());
        out.extend_from_slice(&self.index_off.to_le_bytes());
        out.extend_from_slice(&self.index_len.to_le_bytes());
        out.extend_from_slice(&self.bloom_off.to_le_bytes());
        out.extend_from_slice(&self.bloom_len.to_le_bytes());
        out.extend_from_slice(&self.chunk_id_hi.to_le_bytes());
        encode_opt_bytes(&self.clamp_low, out);
        encode_opt_bytes(&self.clamp_high, out);
        out.push(if self.shared { 1 } else { 0 });
        out.extend_from_slice(&self.tombstone_count.to_le_bytes());
        out.extend_from_slice(&self.pool_id.to_le_bytes());
    }

    fn decode_from(buf: &[u8], cursor: &mut usize) -> Result<Self, ManifestError> {
        let sst_id = read_u64(buf, cursor)?;
        let chunk_id = read_u64(buf, cursor)?;
        let level = read_u32(buf, cursor)?;
        let size_bytes = read_u64(buf, cursor)?;
        let min_key = read_bytes(buf, cursor)?;
        let max_key = read_bytes(buf, cursor)?;
        let num_entries = read_u64(buf, cursor)?;
        let footer_off = read_u64(buf, cursor)?;
        let index_off = read_u64(buf, cursor)?;
        let index_len = read_u32(buf, cursor)?;
        let bloom_off = read_u64(buf, cursor)?;
        let bloom_len = read_u32(buf, cursor)?;
        let chunk_id_hi = read_u64(buf, cursor)?;
        let clamp_low = read_opt_bytes(buf, cursor)?;
        let clamp_high = read_opt_bytes(buf, cursor)?;
        let shared_tag = read_u8(buf, cursor)?;
        let shared = match shared_tag {
            0 => false,
            1 => true,
            _ => return Err(ManifestError::InvalidEncoding("invalid shared flag byte")),
        };
        let tombstone_count = read_u64(buf, cursor)?;
        let pool_id = read_u32(buf, cursor)?;
        Ok(Self {
            sst_id,
            chunk_id,
            level,
            size_bytes,
            min_key,
            max_key,
            num_entries,
            footer_off,
            index_off,
            index_len,
            bloom_off,
            bloom_len,
            chunk_id_hi,
            clamp_low,
            clamp_high,
            shared,
            tombstone_count,
            pool_id,
        })
    }
}

/// Result of splitting an [`LsmManifest`] across a key boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SplitManifestResult {
    /// Left sibling manifest covering keys strictly `< split_key`.
    pub left: LsmManifest,
    /// Right sibling manifest covering keys `>= split_key`.
    pub right: LsmManifest,
    /// SSTables shared between `left` and `right` (with `shared = true`).
    pub shared_ssts: Vec<SstMeta>,
}

/// Complete durable manifest state persisted via `cnode` CAS.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LsmManifest {
    /// Monotonic generation incremented on every flush or compaction commit.
    pub manifest_gen: u64,
    /// Highest WAL LSN durably captured inside committed SSTables.
    pub wal_checkpoint_lsn: u64,
    /// Next SSTable identifier to allocate.
    pub next_sst_id: u64,
    /// Per-level SSTable lists for column family `0` (`levels[0]` = L0, `levels[1]` = L1, ...).
    pub levels: Vec<Vec<SstMeta>>,
    /// Per-level SSTable lists for non-zero column families (`cf_id >= 1`).
    pub extra_cfs: BTreeMap<u32, Vec<Vec<SstMeta>>>,
}

impl LsmManifest {
    /// Create an empty manifest with `num_levels` levels (minimum 1) for CF `0`.
    pub fn new(num_levels: usize) -> Self {
        Self {
            manifest_gen: 0,
            wal_checkpoint_lsn: 0,
            next_sst_id: 1,
            levels: vec![Vec::new(); num_levels.max(1)],
            extra_cfs: BTreeMap::new(),
        }
    }

    /// Borrow levels for `cf_id`, if present.
    pub fn cf_levels(&self, cf_id: u32) -> Option<&[Vec<SstMeta>]> {
        if cf_id == 0 {
            Some(&self.levels)
        } else {
            self.extra_cfs.get(&cf_id).map(|v| v.as_slice())
        }
    }

    /// Mutably borrow levels for `cf_id`, creating the CF and resizing to `min_levels` if needed.
    pub fn cf_levels_mut(&mut self, cf_id: u32, min_levels: usize) -> &mut Vec<Vec<SstMeta>> {
        let min_l = min_levels.max(1);
        let levels = if cf_id == 0 {
            &mut self.levels
        } else {
            self.extra_cfs
                .entry(cf_id)
                .or_insert_with(|| vec![Vec::new(); min_l])
        };
        if levels.len() < min_l {
            levels.resize_with(min_l, Vec::new);
        }
        levels
    }

    /// Return sorted column family identifiers (always includes `0`).
    pub fn cf_ids(&self) -> Vec<u32> {
        let mut ids = Vec::with_capacity(1 + self.extra_cfs.len());
        ids.push(0);
        ids.extend(self.extra_cfs.keys().copied());
        ids
    }

    /// Encode the manifest in v2 binary format with CRC32 trailer.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&MANIFEST_MAGIC);
        out.extend_from_slice(&MANIFEST_VERSION.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&self.manifest_gen.to_le_bytes());
        out.extend_from_slice(&self.wal_checkpoint_lsn.to_le_bytes());
        out.extend_from_slice(&self.next_sst_id.to_le_bytes());

        let num_cfs = 1usize + self.extra_cfs.len();
        out.extend_from_slice(&(num_cfs as u32).to_le_bytes());

        out.extend_from_slice(&0u32.to_le_bytes());
        encode_levels(&self.levels, &mut out);

        for (&cf_id, levels) in &self.extra_cfs {
            out.extend_from_slice(&cf_id.to_le_bytes());
            encode_levels(levels, &mut out);
        }

        let mut hasher = Crc32Hasher::new();
        hasher.update(&out);
        let sum = hasher.finalize();
        out.extend_from_slice(&sum.to_le_bytes());
        out
    }

    /// Decode a v2 manifest frame and verify its CRC32 trailer.
    pub fn decode(bytes: &[u8]) -> Result<Self, ManifestError> {
        if bytes.len() < 4 + 2 + 2 + 8 + 8 + 8 + 4 + 4 {
            return Err(ManifestError::Truncated);
        }
        let split = bytes.len() - 4;
        let payload = &bytes[..split];
        let expected = u32::from_le_bytes([
            bytes[split],
            bytes[split + 1],
            bytes[split + 2],
            bytes[split + 3],
        ]);
        let mut hasher = Crc32Hasher::new();
        hasher.update(payload);
        let actual = hasher.finalize();
        if expected != actual {
            return Err(ManifestError::ChecksumMismatch { expected, actual });
        }
        if payload[0..4] != MANIFEST_MAGIC {
            return Err(ManifestError::InvalidMagic);
        }
        let version = u16::from_le_bytes([payload[4], payload[5]]);
        if version != MANIFEST_VERSION {
            return Err(ManifestError::UnsupportedVersion(version));
        }

        let mut cursor = 8usize;
        let manifest_gen = read_u64(payload, &mut cursor)?;
        let wal_checkpoint_lsn = read_u64(payload, &mut cursor)?;
        let next_sst_id = read_u64(payload, &mut cursor)?;

        let num_cfs = read_u32(payload, &mut cursor)? as usize;
        if num_cfs == 0 || num_cfs > MAX_CFS {
            return Err(ManifestError::InvalidEncoding("num_cfs out of bounds"));
        }
        let mut cf0: Option<Vec<Vec<SstMeta>>> = None;
        let mut extra_cfs: BTreeMap<u32, Vec<Vec<SstMeta>>> = BTreeMap::new();
        for _ in 0..num_cfs {
            let cf_id = read_u32(payload, &mut cursor)?;
            let cf_levels = decode_levels(payload, &mut cursor)?;
            if cf_id == 0 {
                if cf0.is_some() {
                    return Err(ManifestError::InvalidEncoding("duplicate cf 0"));
                }
                cf0 = Some(cf_levels);
            } else if extra_cfs.insert(cf_id, cf_levels).is_some() {
                return Err(ManifestError::InvalidEncoding("duplicate column family id"));
            }
        }
        let levels = cf0.ok_or(ManifestError::InvalidEncoding("manifest missing cf 0"))?;

        if cursor != payload.len() {
            return Err(ManifestError::InvalidEncoding("trailing bytes in manifest"));
        }
        Ok(Self {
            manifest_gen,
            wal_checkpoint_lsn,
            next_sst_id,
            levels,
            extra_cfs,
        })
    }

    /// Iterate over all live SSTables across CF `0` and all extra column families.
    pub fn iter_all_ssts(&self) -> impl Iterator<Item = &SstMeta> {
        self.levels
            .iter()
            .chain(self.extra_cfs.values().flat_map(|levels| levels.iter()))
            .flat_map(|level| level.iter())
    }

    /// Return the set of all live `sst_id`s referenced across all column families and levels.
    pub fn all_live_sst_ids(&self) -> BTreeSet<u64> {
        self.iter_all_ssts().map(|m| m.sst_id).collect()
    }

    /// Return the set of all live lower-64-bit `chunk_id`s across all column families and levels.
    pub fn all_live_chunk_ids(&self) -> BTreeSet<u64> {
        self.iter_all_ssts().map(|m| m.chunk_id).collect()
    }

    /// Return the set of all live 128-bit chunk IDs across all column families and levels.
    pub fn all_live_chunk_ids_128(&self) -> BTreeSet<u128> {
        self.iter_all_ssts().map(|m| m.chunk_id_128()).collect()
    }

    /// Look up metadata for a live SSTable by `sst_id` across all column families.
    pub fn find_sst(&self, sst_id: u64) -> Option<&SstMeta> {
        self.iter_all_ssts().find(|m| m.sst_id == sst_id)
    }

    /// Partition all column families simultaneously at `split_key` without copying SST bytes.
    pub fn split_manifest(&self, split_key: &[u8]) -> Result<SplitManifestResult, ManifestError> {
        self.split_manifest_with_cf_keys(split_key, &BTreeMap::new())
    }

    /// Partition all column families without copying SST bytes, allowing per-CF overrides.
    ///
    /// - `None` (absent from `cf_overrides`): split using `default_split_key`.
    /// - `Some(Some(k))`: split that CF using `k`.
    /// - `Some(None)`: preserve all non-empty SSTs unclamped in both children (marked `shared`).
    pub fn split_manifest_with_cf_keys(
        &self,
        default_split_key: &[u8],
        cf_overrides: &BTreeMap<u32, Option<Vec<u8>>>,
    ) -> Result<SplitManifestResult, ManifestError> {
        if default_split_key.is_empty() {
            return Err(ManifestError::InvalidEncoding("split_key must not be empty"));
        }
        for key_opt in cf_overrides.values() {
            if let Some(k) = key_opt {
                if k.is_empty() {
                    return Err(ManifestError::InvalidEncoding(
                        "CF split_key override must not be empty",
                    ));
                }
            }
        }

        let mut left = LsmManifest {
            manifest_gen: self.manifest_gen.saturating_add(1),
            wal_checkpoint_lsn: self.wal_checkpoint_lsn,
            next_sst_id: self.next_sst_id,
            levels: vec![Vec::new(); self.levels.len().max(1)],
            extra_cfs: BTreeMap::new(),
        };
        let mut right = LsmManifest {
            manifest_gen: self.manifest_gen.saturating_add(1),
            wal_checkpoint_lsn: self.wal_checkpoint_lsn,
            next_sst_id: self.next_sst_id,
            levels: vec![Vec::new(); self.levels.len().max(1)],
            extra_cfs: BTreeMap::new(),
        };
        let mut shared_ssts: Vec<SstMeta> = Vec::new();
        let mut seen_shared: BTreeSet<u64> = BTreeSet::new();

        for cf_id in self.cf_ids() {
            let src_levels = self.cf_levels(cf_id).expect("cf_id from cf_ids()");
            let left_levels = left.cf_levels_mut(cf_id, src_levels.len());
            let right_levels = right.cf_levels_mut(cf_id, src_levels.len());
            let cf_split_key = match cf_overrides.get(&cf_id) {
                Some(None) => None,
                Some(Some(k)) => Some(k.as_slice()),
                None => Some(default_split_key),
            };
            for (lvl_idx, level) in src_levels.iter().enumerate() {
                for meta in level {
                    if meta.is_empty_effective_range() {
                        continue;
                    }
                    let Some(split_key) = cf_split_key else {
                        let mut shared_copy = meta.clone();
                        shared_copy.shared = true;
                        if seen_shared.insert(meta.sst_id) {
                            shared_ssts.push(shared_copy.clone());
                        }
                        left_levels[lvl_idx].push(shared_copy.clone());
                        right_levels[lvl_idx].push(shared_copy);
                        continue;
                    };
                    let max_strictly_below = meta.max_key.as_slice() < split_key
                        || meta.clamp_high.as_deref().is_some_and(|hi| hi <= split_key);
                    let min_at_or_above = meta.effective_min() >= split_key;

                    if max_strictly_below {
                        left_levels[lvl_idx].push(meta.clone());
                    } else if min_at_or_above {
                        right_levels[lvl_idx].push(meta.clone());
                    } else {
                        let mut left_meta = meta.clone();
                        let new_hi = match left_meta.clamp_high.as_deref() {
                            Some(old_hi) if old_hi < split_key => old_hi.to_vec(),
                            _ => split_key.to_vec(),
                        };
                        left_meta.clamp_high = Some(new_hi);

                        let mut right_meta = meta.clone();
                        let new_lo = match right_meta.clamp_low.as_deref() {
                            Some(old_lo) if old_lo > split_key => old_lo.to_vec(),
                            _ => split_key.to_vec(),
                        };
                        right_meta.clamp_low = Some(new_lo);

                        let left_non_empty = !left_meta.is_empty_effective_range();
                        let right_non_empty = !right_meta.is_empty_effective_range();
                        if left_non_empty && right_non_empty {
                            left_meta.shared = true;
                            right_meta.shared = true;
                            if seen_shared.insert(meta.sst_id) {
                                let mut shared_copy = meta.clone();
                                shared_copy.shared = true;
                                shared_ssts.push(shared_copy);
                            }
                            left_levels[lvl_idx].push(left_meta);
                            right_levels[lvl_idx].push(right_meta);
                        } else if left_non_empty {
                            left_levels[lvl_idx].push(left_meta);
                        } else if right_non_empty {
                            right_levels[lvl_idx].push(right_meta);
                        }
                    }
                }
            }
        }

        Ok(SplitManifestResult {
            left,
            right,
            shared_ssts,
        })
    }

    /// Remove all SSTables belonging to `cf_id` and return them for GC.
    pub fn drop_cf(&mut self, cf_id: u32) -> Vec<SstMeta> {
        let mut removed = Vec::new();
        if cf_id == 0 {
            for level in &mut self.levels {
                removed.append(level);
            }
        } else if let Some(levels) = self.extra_cfs.remove(&cf_id) {
            for mut level in levels {
                removed.append(&mut level);
            }
        }
        if !removed.is_empty() {
            self.manifest_gen = self.manifest_gen.saturating_add(1);
        }
        removed
    }
}

fn encode_levels(levels: &[Vec<SstMeta>], out: &mut Vec<u8>) {
    out.extend_from_slice(&(levels.len() as u32).to_le_bytes());
    for level in levels {
        out.extend_from_slice(&(level.len() as u32).to_le_bytes());
        for meta in level {
            meta.encode_into(out);
        }
    }
}

fn decode_levels(
    payload: &[u8],
    cursor: &mut usize,
) -> Result<Vec<Vec<SstMeta>>, ManifestError> {
    let num_levels = read_u32(payload, cursor)? as usize;
    if num_levels == 0 || num_levels > MAX_LEVELS {
        return Err(ManifestError::InvalidEncoding("num_levels out of bounds"));
    }
    let mut levels = Vec::with_capacity(num_levels);
    for _ in 0..num_levels {
        let count = read_u32(payload, cursor)? as usize;
        if count > MAX_SSTS_PER_LEVEL {
            return Err(ManifestError::InvalidEncoding(
                "sst count per level out of bounds",
            ));
        }
        let mut ssts = Vec::with_capacity(count.min(4096));
        for _ in 0..count {
            ssts.push(SstMeta::decode_from(payload, cursor)?);
        }
        levels.push(ssts);
    }
    Ok(levels)
}

fn encode_opt_bytes(opt: &Option<Vec<u8>>, out: &mut Vec<u8>) {
    match opt {
        None => out.push(0),
        Some(bytes) => {
            out.push(1);
            out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            out.extend_from_slice(bytes);
        }
    }
}

fn read_u8(buf: &[u8], cursor: &mut usize) -> Result<u8, ManifestError> {
    if *cursor >= buf.len() {
        return Err(ManifestError::Truncated);
    }
    let val = buf[*cursor];
    *cursor += 1;
    Ok(val)
}

fn read_u32(buf: &[u8], cursor: &mut usize) -> Result<u32, ManifestError> {
    let end = cursor
        .checked_add(4)
        .ok_or(ManifestError::InvalidEncoding("cursor overflow"))?;
    if end > buf.len() {
        return Err(ManifestError::Truncated);
    }
    let val = u32::from_le_bytes([
        buf[*cursor],
        buf[*cursor + 1],
        buf[*cursor + 2],
        buf[*cursor + 3],
    ]);
    *cursor = end;
    Ok(val)
}

fn read_u64(buf: &[u8], cursor: &mut usize) -> Result<u64, ManifestError> {
    let end = cursor
        .checked_add(8)
        .ok_or(ManifestError::InvalidEncoding("cursor overflow"))?;
    if end > buf.len() {
        return Err(ManifestError::Truncated);
    }
    let val = u64::from_le_bytes([
        buf[*cursor],
        buf[*cursor + 1],
        buf[*cursor + 2],
        buf[*cursor + 3],
        buf[*cursor + 4],
        buf[*cursor + 5],
        buf[*cursor + 6],
        buf[*cursor + 7],
    ]);
    *cursor = end;
    Ok(val)
}

fn read_bytes(buf: &[u8], cursor: &mut usize) -> Result<Vec<u8>, ManifestError> {
    let len = read_u32(buf, cursor)? as usize;
    if len > MAX_KEY_BYTES {
        return Err(ManifestError::InvalidEncoding(
            "key length exceeds MAX_KEY_BYTES",
        ));
    }
    let end = cursor
        .checked_add(len)
        .ok_or(ManifestError::InvalidEncoding("byte slice overflow"))?;
    if end > buf.len() {
        return Err(ManifestError::Truncated);
    }
    let out = buf[*cursor..end].to_vec();
    *cursor = end;
    Ok(out)
}

fn read_opt_bytes(buf: &[u8], cursor: &mut usize) -> Result<Option<Vec<u8>>, ManifestError> {
    let tag = read_u8(buf, cursor)?;
    match tag {
        0 => Ok(None),
        1 => Ok(Some(read_bytes(buf, cursor)?)),
        _ => Err(ManifestError::InvalidEncoding("invalid option tag byte")),
    }
}
