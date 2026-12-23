//! SSTable index, footer, and zero-copy streaming builder.

use std::cmp::Ordering;

use crate::bloom::{BloomFilter, DEFAULT_BITS_PER_KEY};
use crate::sstable::{
    common_prefix_len, crc32, decode_framed_block, encode_framed_block, find_shortest_separator,
    next_prefix, put_varint, CompressionCodec, SstError, ValueEntry, ValueEntryRef,
    RESTART_INTERVAL, SST_FOOTER_SIZE, SST_MAGIC, SST_VERSION,
};

/// Single entry inside an SSTable index block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexEntry {
    /// Shortest separator key `>= block.last_key` and `< next_block.first_key`
    /// (for the final block, equals `block.last_key`).
    pub last_key: Vec<u8>,
    /// Byte offset of the data block within the SSTable.
    pub offset: u64,
    /// On-disk byte length of the data block including codec header and CRC32 trailer.
    pub len: u32,
}

/// Decoded SSTable index block mapping `separator_key -> (offset, len)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SstIndex {
    entries: Vec<IndexEntry>,
}

impl SstIndex {
    /// Borrow all index entries in sorted separator order.
    pub fn entries(&self) -> &[IndexEntry] {
        &self.entries
    }

    /// Approximate heap memory footprint in bytes (for byte-weighted meta cache).
    pub fn estimated_bytes(&self) -> usize {
        let keys_bytes: usize = self.entries.iter().map(|e| e.last_key.len()).sum();
        keys_bytes
            + self.entries.len() * std::mem::size_of::<IndexEntry>()
            + std::mem::size_of::<Self>()
    }

    /// Find the index of the first data block whose separator `>= key`.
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

    /// Find the first data block whose separator `>= key`.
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
                let first_ge = self.entries[start..]
                    .partition_point(|e| e.last_key.as_slice() < upper.as_slice());
                (start + first_ge + 1).min(self.entries.len())
            }
            None => self.entries.len(),
        };
        &self.entries[start..end]
    }

    /// Encode the index block with no compression and a CRC32 trailer.
    pub fn encode_into(entries: &[IndexEntry], out: &mut Vec<u8>) {
        Self::encode_into_compressed(entries, CompressionCodec::None, out);
    }

    /// Encode the index block with `codec` and a CRC32 trailer.
    pub fn encode_into_compressed(
        entries: &[IndexEntry],
        codec: CompressionCodec,
        out: &mut Vec<u8>,
    ) {
        Self::try_encode_into_compressed(entries, codec, out).expect("index block exceeds 4 GiB");
    }

    /// Encode the index block with `codec` and a CRC32 trailer.
    pub fn try_encode_into_compressed(
        entries: &[IndexEntry],
        codec: CompressionCodec,
        out: &mut Vec<u8>,
    ) -> Result<(), SstError> {
        let mut raw = Vec::new();
        let entry_count = u32::try_from(entries.len())
            .map_err(|_| SstError::InvalidEncoding("index entry count exceeds u32::MAX"))?;
        raw.extend_from_slice(&entry_count.to_le_bytes());
        for entry in entries {
            let key_len = u32::try_from(entry.last_key.len())
                .map_err(|_| SstError::InvalidEncoding("index key length exceeds u32::MAX"))?;
            raw.extend_from_slice(&key_len.to_le_bytes());
            raw.extend_from_slice(&entry.last_key);
            raw.extend_from_slice(&entry.offset.to_le_bytes());
            raw.extend_from_slice(&entry.len.to_le_bytes());
        }
        encode_framed_block(&raw, codec, out)
    }

    /// Decode a framed (CRC32 + codec header) index block.
    pub fn decode(bytes: &[u8]) -> Result<Self, SstError> {
        let payload = decode_framed_block(bytes)?;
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

/// Incremental builder for immutable `MZST` v2 SSTables.
///
/// Encodes prefix-delta entries directly into a reusable raw block buffer so
/// callers using [`Self::add_borrowed`] avoid cloning keys and values.
pub struct SstBuilder {
    block_size: usize,
    bits_per_key: usize,
    codec: CompressionCodec,
    buf: Vec<u8>,
    block_raw: Vec<u8>,
    block_restarts: Vec<u32>,
    block_entries: u32,
    block_prev_key: Vec<u8>,
    index_entries: Vec<IndexEntry>,
    pending_index_entry: Option<(Vec<u8>, u64, u32)>,
    key_hashes: Vec<(u64, u64)>,
    min_key: Option<Vec<u8>>,
    last_key: Vec<u8>,
    has_last_key: bool,
    num_entries: u64,
    tombstone_count: u64,
}

impl SstBuilder {
    /// Create a new builder targeting `block_size` bytes per data block (uncompressed).
    pub fn new(block_size: usize) -> Self {
        Self::with_options(block_size, DEFAULT_BITS_PER_KEY, CompressionCodec::None)
    }

    /// Create a new builder with explicit data block size and Bloom bits per key.
    pub fn with_bloom(block_size: usize, bits_per_key: usize) -> Self {
        Self::with_options(block_size, bits_per_key, CompressionCodec::None)
    }

    /// Create a new builder with explicit block size, Bloom bits per key, and compression codec.
    pub fn with_options(block_size: usize, bits_per_key: usize, codec: CompressionCodec) -> Self {
        Self {
            block_size: block_size.max(64),
            bits_per_key: bits_per_key.max(1),
            codec,
            buf: Vec::new(),
            block_raw: Vec::new(),
            block_restarts: Vec::new(),
            block_entries: 0,
            block_prev_key: Vec::new(),
            index_entries: Vec::new(),
            pending_index_entry: None,
            key_hashes: Vec::new(),
            min_key: None,
            last_key: Vec::new(),
            has_last_key: false,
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

    /// Actual compressed bytes emitted so far plus the unflushed block estimate.
    pub fn estimated_bytes(&self) -> usize {
        self.buf.len()
            + self.block_raw.len()
            + self.block_restarts.len() * 4
            + SST_FOOTER_SIZE
    }

    /// Append a sorted owned `(key, value)` entry. Keys must be strictly increasing.
    pub fn add(&mut self, key: Vec<u8>, value: ValueEntry) -> Result<(), SstError> {
        self.add_borrowed(&key, value.as_ref())
    }

    /// Append a sorted borrowed `(key, value)` entry without cloning `key` or `value`.
    pub fn add_borrowed(&mut self, key: &[u8], value: ValueEntryRef<'_>) -> Result<(), SstError> {
        if self.has_last_key {
            match key.cmp(self.last_key.as_slice()) {
                Ordering::Greater => {}
                Ordering::Equal | Ordering::Less => return Err(SstError::UnsortedKeys),
            }
        } else {
            self.min_key = Some(key.to_vec());
        }

        let val_bytes = match value {
            ValueEntryRef::Put(v) => v.len(),
            ValueEntryRef::Tombstone => {
                self.tombstone_count += 1;
                0
            }
        };
        let entry_size = 3 + key.len() + val_bytes;

        if self.block_entries > 0 && self.block_raw.len() + entry_size > self.block_size {
            self.flush_current_block()?;
        }

        if let Some((prev_last, offset, len)) = self.pending_index_entry.take() {
            let sep = find_shortest_separator(&prev_last, key);
            self.index_entries.push(IndexEntry {
                last_key: sep,
                offset,
                len,
            });
        }

        let shared = if (self.block_entries as usize).is_multiple_of(RESTART_INTERVAL) {
            let off = u32::try_from(self.block_raw.len())
                .map_err(|_| SstError::InvalidEncoding("block exceeds 4 GiB"))?;
            self.block_restarts.push(off);
            0
        } else {
            common_prefix_len(&self.block_prev_key, key)
        };
        let unshared = &key[shared..];
        let val_len_plus_1: u64 = match value {
            ValueEntryRef::Tombstone => 0,
            ValueEntryRef::Put(val) => (val.len() as u64) + 1,
        };
        put_varint(shared as u64, &mut self.block_raw);
        put_varint(unshared.len() as u64, &mut self.block_raw);
        put_varint(val_len_plus_1, &mut self.block_raw);
        self.block_raw.extend_from_slice(unshared);
        if let ValueEntryRef::Put(val) = value {
            self.block_raw.extend_from_slice(val);
        }

        self.block_prev_key.clear();
        self.block_prev_key.extend_from_slice(key);
        self.block_entries += 1;
        self.last_key.clear();
        self.last_key.extend_from_slice(key);
        self.has_last_key = true;
        self.key_hashes.push(BloomFilter::key_hash(key));
        self.num_entries += 1;
        Ok(())
    }

    fn flush_current_block(&mut self) -> Result<(), SstError> {
        if self.block_entries == 0 {
            return Ok(());
        }
        let offset = self.buf.len() as u64;
        let last_key = self.block_prev_key.clone();

        for off in &self.block_restarts {
            self.block_raw.extend_from_slice(&off.to_le_bytes());
        }
        let num_restarts = u32::try_from(self.block_restarts.len())
            .map_err(|_| SstError::InvalidEncoding("restart count exceeds u32"))?;
        self.block_raw
            .extend_from_slice(&num_restarts.to_le_bytes());
        self.block_raw
            .extend_from_slice(&self.block_entries.to_le_bytes());

        encode_framed_block(&self.block_raw, self.codec, &mut self.buf)?;
        let len = u32::try_from(self.buf.len() as u64 - offset)
            .map_err(|_| SstError::InvalidEncoding("encoded block exceeds 4 GiB"))?;
        self.pending_index_entry = Some((last_key, offset, len));
        self.block_raw.clear();
        self.block_restarts.clear();
        self.block_prev_key.clear();
        self.block_entries = 0;
        Ok(())
    }

    /// Finalize the SSTable, appending the index block, Bloom filter, and 64-byte footer.
    pub fn finish(mut self) -> Result<SstBuildResult, SstError> {
        if self.num_entries == 0 {
            return Err(SstError::InvalidEncoding("cannot build empty SSTable"));
        }
        self.flush_current_block()?;
        if let Some((last_key, offset, len)) = self.pending_index_entry.take() {
            self.index_entries.push(IndexEntry {
                last_key,
                offset,
                len,
            });
        }

        let index_off = self.buf.len() as u64;
        SstIndex::try_encode_into_compressed(&self.index_entries, self.codec, &mut self.buf)?;
        let index_len = u32::try_from(self.buf.len() as u64 - index_off)
            .map_err(|_| SstError::InvalidEncoding("index block exceeds 4 GiB"))?;

        let mut bloom = BloomFilter::new(self.key_hashes.len(), self.bits_per_key);
        for (h1, h2) in &self.key_hashes {
            bloom.insert_hash(*h1, *h2);
        }
        let bloom_off = self.buf.len() as u64;
        bloom.encode_into(&mut self.buf);
        let bloom_len = u32::try_from(self.buf.len() as u64 - bloom_off)
            .map_err(|_| SstError::InvalidEncoding("bloom filter exceeds 4 GiB"))?;

        let num_blocks = u32::try_from(self.index_entries.len())
            .map_err(|_| SstError::InvalidEncoding("block count exceeds u32"))?;
        let footer = SstFooter {
            index_off,
            index_len,
            bloom_off,
            bloom_len,
            num_entries: self.num_entries,
            num_blocks,
        };
        let footer_off = self.buf.len() as u64;
        self.buf.extend_from_slice(&footer.encode());

        Ok(SstBuildResult {
            bytes: self.buf,
            footer,
            min_key: self.min_key.expect("non-empty SSTable has min_key"),
            max_key: self.last_key,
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
