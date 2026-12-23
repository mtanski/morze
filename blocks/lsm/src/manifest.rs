//! Compact binary manifest encoding for LSM levels and SST metadata.

use std::collections::BTreeSet;
use std::fmt;

use crc32fast::Hasher as Crc32Hasher;

use crate::sstable::next_prefix;

/// Magic bytes identifying a serialized `LsmManifest`.
pub const MANIFEST_MAGIC: [u8; 4] = *b"MZMF";

/// Current manifest wire version.
pub const MANIFEST_VERSION: u16 = 1;

/// Errors returned when decoding an `LsmManifest`.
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
                write!(f, "manifest CRC32 mismatch: expected {:#010x}, actual {:#010x}", expected, actual)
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
    /// Immutable `snode` chunk hosting this SSTable.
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
}

impl SstMeta {
    /// Return `true` if `key` lies within `[min_key, max_key]`.
    pub fn overlaps_key(&self, key: &[u8]) -> bool {
        key >= self.min_key.as_slice() && key <= self.max_key.as_slice()
    }

    /// Return `true` if `[min_key, max_key]` intersects `[other_min, other_max]`.
    pub fn overlaps_range(&self, other_min: &[u8], other_max: &[u8]) -> bool {
        self.min_key.as_slice() <= other_max && self.max_key.as_slice() >= other_min
    }

    /// Return `true` if any key starting with `prefix` could lie in `[min_key, max_key]`.
    pub fn overlaps_prefix(&self, prefix: &[u8]) -> bool {
        if self.max_key.as_slice() < prefix {
            return false;
        }
        if let Some(upper) = next_prefix(prefix) {
            if self.min_key.as_slice() >= upper.as_slice() {
                return false;
            }
        }
        true
    }

    /// Combined `(offset, len)` byte span covering both the index block and Bloom filter.
    pub fn meta_region(&self) -> (u64, u32) {
        let start = self.index_off.min(self.bloom_off);
        let end_index = self.index_off.saturating_add(self.index_len as u64);
        let end_bloom = self.bloom_off.saturating_add(self.bloom_len as u64);
        let end = end_index.max(end_bloom);
        (start, end.saturating_sub(start) as u32)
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
        })
    }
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
    /// Per-level SSTable lists (`levels[0]` = L0, `levels[1]` = L1, ...).
    pub levels: Vec<Vec<SstMeta>>,
}

impl LsmManifest {
    /// Create an empty manifest with `num_levels` levels (minimum 1).
    pub fn new(num_levels: usize) -> Self {
        Self {
            manifest_gen: 0,
            wal_checkpoint_lsn: 0,
            next_sst_id: 1,
            levels: vec![Vec::new(); num_levels.max(1)],
        }
    }

    /// Encode the manifest into a compact binary frame with CRC32 trailer.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&MANIFEST_MAGIC);
        out.extend_from_slice(&MANIFEST_VERSION.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&self.manifest_gen.to_le_bytes());
        out.extend_from_slice(&self.wal_checkpoint_lsn.to_le_bytes());
        out.extend_from_slice(&self.next_sst_id.to_le_bytes());
        out.extend_from_slice(&(self.levels.len() as u32).to_le_bytes());
        for level in &self.levels {
            out.extend_from_slice(&(level.len() as u32).to_le_bytes());
            for meta in level {
                meta.encode_into(&mut out);
            }
        }
        let mut hasher = Crc32Hasher::new();
        hasher.update(&out);
        let sum = hasher.finalize();
        out.extend_from_slice(&sum.to_le_bytes());
        out
    }

    /// Decode a manifest frame and verify its CRC32 trailer.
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
        let num_levels = read_u32(payload, &mut cursor)? as usize;
        if num_levels == 0 {
            return Err(ManifestError::InvalidEncoding("manifest must have at least one level"));
        }
        let mut levels = Vec::with_capacity(num_levels.min(64));
        for _ in 0..num_levels {
            let count = read_u32(payload, &mut cursor)? as usize;
            let mut ssts = Vec::with_capacity(count.min(4096));
            for _ in 0..count {
                ssts.push(SstMeta::decode_from(payload, &mut cursor)?);
            }
            levels.push(ssts);
        }
        if cursor != payload.len() {
            return Err(ManifestError::InvalidEncoding("trailing bytes in manifest"));
        }
        Ok(Self {
            manifest_gen,
            wal_checkpoint_lsn,
            next_sst_id,
            levels,
        })
    }

    /// Return the set of all live `sst_id`s referenced across all levels.
    pub fn all_live_sst_ids(&self) -> BTreeSet<u64> {
        let mut ids = BTreeSet::new();
        for level in &self.levels {
            for meta in level {
                ids.insert(meta.sst_id);
            }
        }
        ids
    }

    /// Return the set of all live `chunk_id`s referenced across all levels.
    pub fn all_live_chunk_ids(&self) -> BTreeSet<u64> {
        let mut ids = BTreeSet::new();
        for level in &self.levels {
            for meta in level {
                ids.insert(meta.chunk_id);
            }
        }
        ids
    }

    /// Look up metadata for a live SSTable by `sst_id`.
    pub fn find_sst(&self, sst_id: u64) -> Option<&SstMeta> {
        for level in &self.levels {
            if let Some(meta) = level.iter().find(|m| m.sst_id == sst_id) {
                return Some(meta);
            }
        }
        None
    }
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
