//! Immutable MZST SSTable builder and sans-IO decoder.

use std::cmp::Ordering;
use std::fmt;

use crc32fast::Hasher as Crc32Hasher;

use crate::bloom::{BloomError, BloomFilter, DEFAULT_BITS_PER_KEY};

/// Magic bytes identifying an MZST SSTable footer.
pub const SST_MAGIC: [u8; 4] = *b"MZST";

/// Current on-disk SSTable format version.
pub const SST_VERSION: u16 = 1;

/// Fixed footer size in bytes.
pub const SST_FOOTER_SIZE: usize = 64;

/// Default target uncompressed data block size (16 KiB).
pub const DEFAULT_BLOCK_SIZE: usize = 16 * 1024;

/// Entry stored inside a MemTable or SSTable data block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValueEntry {
    /// Live key-value binding.
    Put(Vec<u8>),
    /// Deletion marker shadowing older levels.
    Tombstone,
}

/// Errors returned when building or decoding SSTables.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SstError {
    /// Footer magic did not match `MZST`.
    InvalidMagic,
    /// Footer version is not supported by this reader.
    UnsupportedVersion(u16),
    /// Buffer ended before the structure was complete.
    Truncated,
    /// CRC32 verification failed.
    ChecksumMismatch {
        /// CRC stored in the structure trailer.
        expected: u32,
        /// CRC recomputed from the payload bytes.
        actual: u32,
    },
    /// Structural encoding error.
    InvalidEncoding(&'static str),
    /// Builder received keys out of strictly ascending order.
    UnsortedKeys,
    /// Bloom filter decode failure.
    Bloom(BloomError),
}

impl fmt::Display for SstError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SstError::InvalidMagic => write!(f, "invalid SSTable magic"),
            SstError::UnsupportedVersion(v) => write!(f, "unsupported SSTable version: {}", v),
            SstError::Truncated => write!(f, "SSTable data truncated"),
            SstError::ChecksumMismatch { expected, actual } => {
                write!(f, "SSTable CRC32 mismatch: expected {:#010x}, actual {:#010x}", expected, actual)
            }
            SstError::InvalidEncoding(msg) => write!(f, "invalid SSTable encoding: {}", msg),
            SstError::UnsortedKeys => write!(f, "SSTable keys must be strictly sorted"),
            SstError::Bloom(err) => write!(f, "{}", err),
        }
    }
}

impl std::error::Error for SstError {}

impl From<BloomError> for SstError {
    fn from(err: BloomError) -> Self {
        SstError::Bloom(err)
    }
}

#[inline]
fn crc32(data: &[u8]) -> u32 {
    let mut hasher = Crc32Hasher::new();
    hasher.update(data);
    hasher.finalize()
}

fn verify_crc_trailer(bytes: &[u8]) -> Result<&[u8], SstError> {
    if bytes.len() < 4 {
        return Err(SstError::Truncated);
    }
    let split = bytes.len() - 4;
    let payload = &bytes[..split];
    let expected = u32::from_le_bytes([
        bytes[split],
        bytes[split + 1],
        bytes[split + 2],
        bytes[split + 3],
    ]);
    let actual = crc32(payload);
    if expected != actual {
        return Err(SstError::ChecksumMismatch { expected, actual });
    }
    Ok(payload)
}

/// Decoded SSTable data block containing sorted `(key, ValueEntry)` pairs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SstBlock {
    entries: Vec<(Vec<u8>, ValueEntry)>,
}

impl SstBlock {
    /// Borrow all sorted entries in the block.
    pub fn entries(&self) -> &[(Vec<u8>, ValueEntry)] {
        &self.entries
    }

    /// Consume the block and return its owned sorted entries.
    pub fn into_entries(self) -> Vec<(Vec<u8>, ValueEntry)> {
        self.entries
    }

    /// Binary search for `key` inside this block.
    pub fn get(&self, key: &[u8]) -> Option<&ValueEntry> {
        let idx = self
            .entries
            .binary_search_by(|(k, _)| k.as_slice().cmp(key))
            .ok()?;
        Some(&self.entries[idx].1)
    }

    /// Encode sorted entries into a CRC32-protected data block appended to `out`.
    pub fn encode_into(entries: &[(Vec<u8>, ValueEntry)], out: &mut Vec<u8>) {
        let start = out.len();
        out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        for (key, value) in entries {
            match value {
                ValueEntry::Tombstone => {
                    out.push(0);
                    out.extend_from_slice(&(key.len() as u32).to_le_bytes());
                    out.extend_from_slice(&0u32.to_le_bytes());
                    out.extend_from_slice(key);
                }
                ValueEntry::Put(val) => {
                    out.push(1);
                    out.extend_from_slice(&(key.len() as u32).to_le_bytes());
                    out.extend_from_slice(&(val.len() as u32).to_le_bytes());
                    out.extend_from_slice(key);
                    out.extend_from_slice(val);
                }
            }
        }
        let sum = crc32(&out[start..]);
        out.extend_from_slice(&sum.to_le_bytes());
    }

    /// Decode a data block and verify its CRC32 trailer.
    pub fn decode(bytes: &[u8]) -> Result<Self, SstError> {
        let payload = verify_crc_trailer(bytes)?;
        if payload.len() < 4 {
            return Err(SstError::Truncated);
        }
        let count = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]) as usize;
        let mut cursor = 4usize;
        let mut entries = Vec::with_capacity(count.min(4096));
        for _ in 0..count {
            if cursor + 9 > payload.len() {
                return Err(SstError::Truncated);
            }
            let tag = payload[cursor];
            let key_len = u32::from_le_bytes([
                payload[cursor + 1],
                payload[cursor + 2],
                payload[cursor + 3],
                payload[cursor + 4],
            ]) as usize;
            let val_len = u32::from_le_bytes([
                payload[cursor + 5],
                payload[cursor + 6],
                payload[cursor + 7],
                payload[cursor + 8],
            ]) as usize;
            cursor += 9;

            let end_key = cursor
                .checked_add(key_len)
                .ok_or(SstError::InvalidEncoding("key length overflow"))?;
            let end_val = end_key
                .checked_add(val_len)
                .ok_or(SstError::InvalidEncoding("value length overflow"))?;
            if end_val > payload.len() {
                return Err(SstError::Truncated);
            }
            let key = payload[cursor..end_key].to_vec();
            let entry = match tag {
                0 => {
                    if val_len != 0 {
                        return Err(SstError::InvalidEncoding("tombstone with non-zero value"));
                    }
                    ValueEntry::Tombstone
                }
                1 => ValueEntry::Put(payload[end_key..end_val].to_vec()),
                _ => return Err(SstError::InvalidEncoding("unknown entry tag")),
            };
            entries.push((key, entry));
            cursor = end_val;
        }
        if cursor != payload.len() {
            return Err(SstError::InvalidEncoding("trailing bytes in data block"));
        }
        Ok(Self { entries })
    }
}

/// Single entry inside an SSTable index block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexEntry {
    /// Highest key present in the referenced data block.
    pub last_key: Vec<u8>,
    /// Byte offset of the data block within the SSTable.
    pub offset: u64,
    /// Byte length of the data block including its CRC32 trailer.
    pub len: u32,
}

/// Decoded SSTable index block mapping `last_key -> (offset, len)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SstIndex {
    entries: Vec<IndexEntry>,
}

impl SstIndex {
    /// Borrow all index entries in sorted `last_key` order.
    pub fn entries(&self) -> &[IndexEntry] {
        &self.entries
    }

    /// Find the index of the first data block whose `last_key >= key`.
    pub fn find_block_idx(&self, key: &[u8]) -> Option<usize> {
        let idx = self
            .entries
            .partition_point(|e| e.last_key.as_slice() < key);
        if idx < self.entries.len() {
            Some(idx)
        } else {
            None
        }
    }

    /// Find the first data block whose `last_key >= key`.
    pub fn find_block(&self, key: &[u8]) -> Option<&IndexEntry> {
        self.find_block_idx(key).map(|idx| &self.entries[idx])
    }

    /// Return index entries whose key range may overlap keys starting with `prefix`.
    pub fn find_blocks_for_prefix(&self, prefix: &[u8]) -> &[IndexEntry] {
        let start = self
            .entries
            .partition_point(|e| e.last_key.as_slice() < prefix);
        if start >= self.entries.len() {
            return &[];
        }
        let end = match next_prefix(prefix) {
            Some(upper) => {
                let mut idx = start;
                while idx < self.entries.len() {
                    if idx > start && self.entries[idx - 1].last_key.as_slice() >= upper.as_slice() {
                        break;
                    }
                    idx += 1;
                }
                idx
            }
            None => self.entries.len(),
        };
        &self.entries[start..end]
    }

    /// Encode the index block with a CRC32 trailer.
    pub fn encode_into(entries: &[IndexEntry], out: &mut Vec<u8>) {
        let start = out.len();
        out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        for entry in entries {
            out.extend_from_slice(&(entry.last_key.len() as u32).to_le_bytes());
            out.extend_from_slice(&entry.last_key);
            out.extend_from_slice(&entry.offset.to_le_bytes());
            out.extend_from_slice(&entry.len.to_le_bytes());
        }
        let sum = crc32(&out[start..]);
        out.extend_from_slice(&sum.to_le_bytes());
    }

    /// Decode an index block and verify its CRC32 trailer.
    pub fn decode(bytes: &[u8]) -> Result<Self, SstError> {
        let payload = verify_crc_trailer(bytes)?;
        if payload.len() < 4 {
            return Err(SstError::Truncated);
        }
        let count = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]) as usize;
        let mut cursor = 4usize;
        let mut entries = Vec::with_capacity(count.min(4096));
        for _ in 0..count {
            if cursor + 4 > payload.len() {
                return Err(SstError::Truncated);
            }
            let key_len = u32::from_le_bytes([
                payload[cursor],
                payload[cursor + 1],
                payload[cursor + 2],
                payload[cursor + 3],
            ]) as usize;
            cursor += 4;
            let end_key = cursor
                .checked_add(key_len)
                .ok_or(SstError::InvalidEncoding("index key length overflow"))?;
            let end_entry = end_key
                .checked_add(12)
                .ok_or(SstError::InvalidEncoding("index entry overflow"))?;
            if end_entry > payload.len() {
                return Err(SstError::Truncated);
            }
            let last_key = payload[cursor..end_key].to_vec();
            let offset = u64::from_le_bytes([
                payload[end_key],
                payload[end_key + 1],
                payload[end_key + 2],
                payload[end_key + 3],
                payload[end_key + 4],
                payload[end_key + 5],
                payload[end_key + 6],
                payload[end_key + 7],
            ]);
            let len = u32::from_le_bytes([
                payload[end_key + 8],
                payload[end_key + 9],
                payload[end_key + 10],
                payload[end_key + 11],
            ]);
            entries.push(IndexEntry {
                last_key,
                offset,
                len,
            });
            cursor = end_entry;
        }
        if cursor != payload.len() {
            return Err(SstError::InvalidEncoding("trailing bytes in index block"));
        }
        Ok(Self { entries })
    }
}

/// Fixed 64-byte `MZST` footer describing an SSTable's metadata regions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SstFooter {
    /// Byte offset of the index block.
    pub index_off: u64,
    /// Byte length of the index block.
    pub index_len: u32,
    /// Byte offset of the Bloom filter block.
    pub bloom_off: u64,
    /// Byte length of the Bloom filter block.
    pub bloom_len: u32,
    /// Total number of key-value/tombstone entries in the SSTable.
    pub num_entries: u64,
    /// Total number of data blocks in the SSTable.
    pub num_blocks: u32,
}

impl SstFooter {
    /// Encode the footer into a fixed 64-byte array with CRC32 at bytes `60..64`.
    pub fn encode(&self) -> [u8; SST_FOOTER_SIZE] {
        let mut buf = [0u8; SST_FOOTER_SIZE];
        buf[0..4].copy_from_slice(&SST_MAGIC);
        buf[4..6].copy_from_slice(&SST_VERSION.to_le_bytes());
        buf[6..8].copy_from_slice(&0u16.to_le_bytes());
        buf[8..16].copy_from_slice(&self.index_off.to_le_bytes());
        buf[16..20].copy_from_slice(&self.index_len.to_le_bytes());
        buf[20..24].copy_from_slice(&self.bloom_len.to_le_bytes());
        buf[24..32].copy_from_slice(&self.bloom_off.to_le_bytes());
        buf[32..40].copy_from_slice(&self.num_entries.to_le_bytes());
        buf[40..44].copy_from_slice(&self.num_blocks.to_le_bytes());
        let sum = crc32(&buf[..60]);
        buf[60..64].copy_from_slice(&sum.to_le_bytes());
        buf
    }

    /// Decode and verify a fixed 64-byte `MZST` footer.
    pub fn decode(bytes: &[u8]) -> Result<Self, SstError> {
        if bytes.len() != SST_FOOTER_SIZE {
            return Err(SstError::Truncated);
        }
        if bytes[0..4] != SST_MAGIC {
            return Err(SstError::InvalidMagic);
        }
        let version = u16::from_le_bytes([bytes[4], bytes[5]]);
        if version != SST_VERSION {
            return Err(SstError::UnsupportedVersion(version));
        }
        let expected = u32::from_le_bytes([bytes[60], bytes[61], bytes[62], bytes[63]]);
        let actual = crc32(&bytes[..60]);
        if expected != actual {
            return Err(SstError::ChecksumMismatch { expected, actual });
        }
        let index_off = u64::from_le_bytes([
            bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
        ]);
        let index_len = u32::from_le_bytes([bytes[16], bytes[17], bytes[18], bytes[19]]);
        let bloom_len = u32::from_le_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]);
        let bloom_off = u64::from_le_bytes([
            bytes[24], bytes[25], bytes[26], bytes[27], bytes[28], bytes[29], bytes[30], bytes[31],
        ]);
        let num_entries = u64::from_le_bytes([
            bytes[32], bytes[33], bytes[34], bytes[35], bytes[36], bytes[37], bytes[38], bytes[39],
        ]);
        let num_blocks = u32::from_le_bytes([bytes[40], bytes[41], bytes[42], bytes[43]]);
        Ok(Self {
            index_off,
            index_len,
            bloom_off,
            bloom_len,
            num_entries,
            num_blocks,
        })
    }
}

/// Output produced by [`SstBuilder::finish`].
#[derive(Debug, Clone)]
pub struct SstBuildResult {
    /// Complete immutable SSTable bytes ready to write into an `snode` chunk.
    pub bytes: Vec<u8>,
    /// Decoded footer metadata.
    pub footer: SstFooter,
    /// Smallest key stored in the SSTable.
    pub min_key: Vec<u8>,
    /// Largest key stored in the SSTable.
    pub max_key: Vec<u8>,
    /// Total entries stored (puts + tombstones).
    pub num_entries: u64,
    /// Total tombstone entries stored.
    pub tombstone_count: u64,
    /// Offset of the 64-byte footer within `bytes`.
    pub footer_off: u64,
    /// Offset of the index block within `bytes`.
    pub index_off: u64,
    /// Length of the index block.
    pub index_len: u32,
    /// Offset of the Bloom filter block within `bytes`.
    pub bloom_off: u64,
    /// Length of the Bloom filter block.
    pub bloom_len: u32,
}

/// Incremental builder for immutable `MZST` SSTables.
pub struct SstBuilder {
    block_size: usize,
    bits_per_key: usize,
    buf: Vec<u8>,
    current_block: Vec<(Vec<u8>, ValueEntry)>,
    current_block_bytes: usize,
    index_entries: Vec<IndexEntry>,
    key_hashes: Vec<(u64, u64)>,
    min_key: Option<Vec<u8>>,
    last_key: Option<Vec<u8>>,
    num_entries: u64,
    tombstone_count: u64,
}

impl SstBuilder {
    /// Create a new builder targeting `block_size` bytes per data block.
    pub fn new(block_size: usize) -> Self {
        Self::with_bloom(block_size, DEFAULT_BITS_PER_KEY)
    }

    /// Create a new builder with explicit data block size and Bloom bits per key.
    pub fn with_bloom(block_size: usize, bits_per_key: usize) -> Self {
        Self {
            block_size: block_size.max(64),
            bits_per_key: bits_per_key.max(1),
            buf: Vec::new(),
            current_block: Vec::new(),
            current_block_bytes: 0,
            index_entries: Vec::new(),
            key_hashes: Vec::new(),
            min_key: None,
            last_key: None,
            num_entries: 0,
            tombstone_count: 0,
        }
    }

    /// Return `true` if no entries have been added yet.
    pub fn is_empty(&self) -> bool {
        self.num_entries == 0
    }

    /// Total number of entries added so far.
    pub fn len(&self) -> u64 {
        self.num_entries
    }

    /// Approximate encoded byte size accumulated so far.
    pub fn estimated_bytes(&self) -> usize {
        self.buf.len() + self.current_block_bytes + SST_FOOTER_SIZE
    }

    /// Append a sorted `(key, value)` entry. Keys must be strictly increasing.
    pub fn add(&mut self, key: Vec<u8>, value: ValueEntry) -> Result<(), SstError> {
        if let Some(prev) = &self.last_key {
            match key.as_slice().cmp(prev.as_slice()) {
                Ordering::Greater => {}
                Ordering::Equal | Ordering::Less => return Err(SstError::UnsortedKeys),
            }
        } else {
            self.min_key = Some(key.clone());
        }

        let val_bytes = match &value {
            ValueEntry::Put(v) => v.len(),
            ValueEntry::Tombstone => {
                self.tombstone_count += 1;
                0
            }
        };
        let entry_size = 9 + key.len() + val_bytes;

        if !self.current_block.is_empty() && self.current_block_bytes + entry_size > self.block_size
        {
            self.flush_current_block();
        }

        self.last_key = Some(key.clone());
        self.key_hashes.push(BloomFilter::key_hash(&key));
        self.current_block.push((key, value));
        self.current_block_bytes += entry_size;
        self.num_entries += 1;
        Ok(())
    }

    fn flush_current_block(&mut self) {
        if self.current_block.is_empty() {
            return;
        }
        let offset = self.buf.len() as u64;
        let last_key = self
            .current_block
            .last()
            .expect("current_block checked non-empty")
            .0
            .clone();
        SstBlock::encode_into(&self.current_block, &mut self.buf);
        let len = (self.buf.len() as u64 - offset) as u32;
        self.index_entries.push(IndexEntry {
            last_key,
            offset,
            len,
        });
        self.current_block.clear();
        self.current_block_bytes = 0;
    }

    /// Finalize the SSTable, appending the index block, Bloom filter, and 64-byte footer.
    pub fn finish(mut self) -> Result<SstBuildResult, SstError> {
        if self.num_entries == 0 {
            return Err(SstError::InvalidEncoding("cannot build empty SSTable"));
        }
        self.flush_current_block();

        let index_off = self.buf.len() as u64;
        SstIndex::encode_into(&self.index_entries, &mut self.buf);
        let index_len = (self.buf.len() as u64 - index_off) as u32;

        let mut bloom = BloomFilter::new(self.key_hashes.len(), self.bits_per_key);
        for (h1, h2) in &self.key_hashes {
            bloom.insert_hash(*h1, *h2);
        }
        let bloom_off = self.buf.len() as u64;
        bloom.encode_into(&mut self.buf);
        let bloom_len = (self.buf.len() as u64 - bloom_off) as u32;

        let footer = SstFooter {
            index_off,
            index_len,
            bloom_off,
            bloom_len,
            num_entries: self.num_entries,
            num_blocks: self.index_entries.len() as u32,
        };
        let footer_off = self.buf.len() as u64;
        self.buf.extend_from_slice(&footer.encode());

        Ok(SstBuildResult {
            bytes: self.buf,
            footer,
            min_key: self.min_key.expect("non-empty SSTable has min_key"),
            max_key: self.last_key.expect("non-empty SSTable has max_key"),
            num_entries: self.num_entries,
            tombstone_count: self.tombstone_count,
            footer_off,
            index_off,
            index_len,
            bloom_off,
            bloom_len,
        })
    }
}

/// Compute the exclusive upper bound key for a given byte prefix, if one exists.
pub(crate) fn next_prefix(prefix: &[u8]) -> Option<Vec<u8>> {
    for i in (0..prefix.len()).rev() {
        if prefix[i] < u8::MAX {
            let mut out = prefix[..=i].to_vec();
            out[i] += 1;
            return Some(out);
        }
    }
    None
}
