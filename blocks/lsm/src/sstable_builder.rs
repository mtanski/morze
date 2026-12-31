//! SSTable index (with embedded table schemas), footer, and zero-copy MZST v3 PAX builder.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::bloom::{BloomFilter, DEFAULT_BITS_PER_KEY};
use crate::column_codec::{
    encode_column, ColumnType, ColumnValue, OwnedColumnValue, RowCodec, TableSchema,
    MAX_BLOCK_ROWS, MAX_SCHEMA_COLUMNS,
};
use crate::sstable::{
    common_prefix_len, crc32, decode_framed_block, encode_framed_block, encode_tombstone_header,
    find_shortest_separator, next_prefix, put_varint, BlockKind, CompressionCodec, SstError,
    ValueEntry, ValueEntryRef, RESTART_INTERVAL, SST_FOOTER_SIZE, SST_MAGIC, SST_VERSION,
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

/// Decoded SSTable index block mapping `separator_key -> (offset, len)` plus any
/// deduplicated [`TableSchema`] descriptors referenced by `ColumnarPax` blocks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SstIndex {
    entries: Vec<IndexEntry>,
    schemas: Vec<TableSchema>,
}

impl SstIndex {
    /// Borrow all index entries in sorted separator order.
    pub fn entries(&self) -> &[IndexEntry] {
        &self.entries
    }

    /// Borrow all [`TableSchema`] descriptors embedded in this SSTable index.
    pub fn schemas(&self) -> &[TableSchema] {
        &self.schemas
    }

    /// Approximate heap memory footprint in bytes (for byte-weighted meta cache).
    pub fn estimated_bytes(&self) -> usize {
        let keys_bytes: usize = self.entries.iter().map(|e| e.last_key.len()).sum();
        let schema_bytes: usize = self.schemas.iter().map(|s| 4 + s.columns.len()).sum();
        keys_bytes
            + schema_bytes
            + self.entries.len() * std::mem::size_of::<IndexEntry>()
            + self.schemas.len() * std::mem::size_of::<TableSchema>()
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

    /// Encode the index block with `codec` and a CRC32 trailer (no embedded schemas).
    pub fn encode_into_compressed(
        entries: &[IndexEntry],
        codec: CompressionCodec,
        out: &mut Vec<u8>,
    ) {
        let _ = Self::try_encode_into_compressed_with_schemas(entries, &[], codec, out);
    }

    /// Encode the index block with `codec` and a CRC32 trailer (no embedded schemas).
    pub fn try_encode_into_compressed(
        entries: &[IndexEntry],
        codec: CompressionCodec,
        out: &mut Vec<u8>,
    ) -> Result<(), SstError> {
        Self::try_encode_into_compressed_with_schemas(entries, &[], codec, out)
    }

    /// Encode the index block including embedded [`TableSchema`] descriptors.
    pub fn try_encode_into_compressed_with_schemas(
        entries: &[IndexEntry],
        schemas: &[TableSchema],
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
        let schema_count = u16::try_from(schemas.len())
            .map_err(|_| SstError::InvalidEncoding("schema count exceeds u16::MAX"))?;
        raw.extend_from_slice(&schema_count.to_le_bytes());
        for schema in schemas {
            schema.encode_into(&mut raw)?;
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
        if cursor + 2 > payload.len() {
            return Err(SstError::Truncated);
        }
        let schema_count = u16::from_le_bytes([payload[cursor], payload[cursor + 1]]) as usize;
        cursor += 2;
        let mut schemas = Vec::with_capacity(schema_count.min(256));
        for _ in 0..schema_count {
            let (schema, consumed) = TableSchema::decode(&payload[cursor..])?;
            schemas.push(schema);
            cursor += consumed;
        }
        if cursor != payload.len() {
            return Err(SstError::InvalidEncoding("trailing bytes in index block"));
        }
        Ok(Self { entries, schemas })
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

/// Incremental builder for immutable `MZST` v3 SSTables (supporting `RawKv` and `ColumnarPax`).
pub struct SstBuilder {
    block_size: usize,
    bits_per_key: usize,
    codec: CompressionCodec,
    row_codec: Option<Arc<dyn RowCodec>>,
    schemas: BTreeMap<u16, TableSchema>,
    buf: Vec<u8>,
    // Pending block key section (prefix-delta keys only).
    block_keys: Vec<u8>,
    block_restarts: Vec<u32>,
    block_entries: u32,
    block_prev_key: Vec<u8>,
    // Pending block tombstone flags and live row values (contiguous scratch buffers).
    block_is_live: Vec<bool>,
    block_live_key_buf: Vec<u8>,
    block_live_key_ranges: Vec<(usize, usize)>,
    block_val_buf: Vec<u8>,
    block_val_ranges: Vec<(usize, usize)>,
    // Index & bloom state.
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
            row_codec: None,
            schemas: BTreeMap::new(),
            buf: Vec::new(),
            block_keys: Vec::new(),
            block_restarts: Vec::new(),
            block_entries: 0,
            block_prev_key: Vec::new(),
            block_is_live: Vec::with_capacity(MAX_BLOCK_ROWS),
            block_live_key_buf: Vec::new(),
            block_live_key_ranges: Vec::with_capacity(MAX_BLOCK_ROWS),
            block_val_buf: Vec::new(),
            block_val_ranges: Vec::with_capacity(MAX_BLOCK_ROWS),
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

    /// Attach an optional [`RowCodec`] so matching data blocks are written as
    /// [`BlockKind::ColumnarPax`].
    pub fn with_row_codec(mut self, row_codec: Option<Arc<dyn RowCodec>>) -> Self {
        self.row_codec = row_codec;
        self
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
            + self.block_keys.len()
            + self.block_val_buf.len()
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
        let est_block = self.block_keys.len() + self.block_val_buf.len() + entry_size;

        if self.block_entries > 0
            && (self.block_entries as usize >= MAX_BLOCK_ROWS || est_block > self.block_size)
        {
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
            let off = u32::try_from(self.block_keys.len())
                .map_err(|_| SstError::InvalidEncoding("key section exceeds 4 GiB"))?;
            self.block_restarts.push(off);
            0
        } else {
            common_prefix_len(&self.block_prev_key, key)
        };
        let unshared = &key[shared..];
        put_varint(shared as u64, &mut self.block_keys);
        put_varint(unshared.len() as u64, &mut self.block_keys);
        self.block_keys.extend_from_slice(unshared);

        match value {
            ValueEntryRef::Put(val) => {
                self.block_is_live.push(true);
                if self.row_codec.is_some() {
                    let ks = self.block_live_key_buf.len();
                    self.block_live_key_buf.extend_from_slice(key);
                    self.block_live_key_ranges
                        .push((ks, self.block_live_key_buf.len()));
                }
                let vs = self.block_val_buf.len();
                self.block_val_buf.extend_from_slice(val);
                self.block_val_ranges.push((vs, self.block_val_buf.len()));
            }
            ValueEntryRef::Tombstone => {
                self.block_is_live.push(false);
            }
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

    fn try_encode_pax_value_section(
        &mut self,
        codec: &dyn RowCodec,
        out: &mut Vec<u8>,
    ) -> Result<bool, SstError> {
        let live_count = self.block_val_ranges.len();
        if live_count == 0 {
            return Ok(false);
        }

        // Decode every live row; bail out to RawKv if any row does not match a registered schema.
        let mut runs: Vec<(u16, u64)> = Vec::new();
        let mut table_cols: BTreeMap<u16, Vec<Vec<Option<OwnedColumnValue>>>> = BTreeMap::new();
        let mut row_cols: Vec<Option<ColumnValue<'_>>> = Vec::new();
        let mut used_schemas: Vec<(u16, TableSchema)> = Vec::new();

        for i in 0..live_count {
            let (ks, ke) = self.block_live_key_ranges[i];
            let key = &self.block_live_key_buf[ks..ke];
            let Some(tid) = codec.table_id_for_key(key) else {
                return Ok(false);
            };
            let Some(schema) = codec.schema(tid) else {
                return Ok(false);
            };
            if schema.columns.len() > MAX_SCHEMA_COLUMNS {
                return Ok(false);
            }
            let (vs, ve) = self.block_val_ranges[i];
            let val = &self.block_val_buf[vs..ve];
            row_cols.clear();
            if codec.decode_row(tid, val, &mut row_cols).is_err() {
                return Ok(false);
            }
            if row_cols.len() != schema.columns.len() {
                return Ok(false);
            }
            for (c, opt) in row_cols.iter().enumerate() {
                if let Some(cv) = opt {
                    if cv.column_type() != schema.columns[c] {
                        return Ok(false);
                    }
                }
            }

            if let Some(last) = runs.last_mut() {
                if last.0 == tid {
                    last.1 += 1;
                } else {
                    runs.push((tid, 1));
                }
            } else {
                runs.push((tid, 1));
            }

            let cols = table_cols.entry(tid).or_insert_with(|| {
                used_schemas.push((tid, schema.clone()));
                (0..schema.columns.len()).map(|_| Vec::new()).collect()
            });
            for (c, opt) in row_cols.iter().enumerate() {
                cols[c].push(opt.map(|cv| cv.to_owned_value()));
            }
        }

        // Write RLE-encoded table_id stream.
        put_varint(runs.len() as u64, out);
        for &(tid, run_len) in &runs {
            out.extend_from_slice(&tid.to_le_bytes());
            put_varint(run_len, out);
        }

        let num_tables = u16::try_from(table_cols.len())
            .map_err(|_| SstError::InvalidEncoding("PAX table count overflows u16"))?;
        out.extend_from_slice(&num_tables.to_le_bytes());

        // Write each sorted table's header, column directory, and concatenated column payloads.
        let mut col_payloads: Vec<u8> = Vec::new();
        let mut col_lens: Vec<u32> = Vec::new();
        let mut borrowed_col: Vec<Option<ColumnValue<'_>>> = Vec::new();
        for (tid, cols) in &table_cols {
            let schema = codec
                .schema(*tid)
                .ok_or(SstError::InvalidEncoding("schema disappeared during flush"))?;
            let row_count_usize = cols.first().map_or(0, Vec::len);
            let row_count = u16::try_from(row_count_usize)
                .map_err(|_| SstError::InvalidEncoding("PAX table row_count overflows u16"))?;
            let num_cols = u16::try_from(cols.len())
                .map_err(|_| SstError::InvalidEncoding("PAX num_cols overflows u16"))?;

            col_payloads.clear();
            col_lens.clear();
            for (c, col_vec) in cols.iter().enumerate() {
                borrowed_col.clear();
                for opt in col_vec {
                    borrowed_col.push(opt.as_ref().map(|ov| ov.as_borrowed()));
                }
                let start = col_payloads.len();
                encode_column(schema.columns[c], &borrowed_col, &mut col_payloads)?;
                let clen = u32::try_from(col_payloads.len() - start)
                    .map_err(|_| SstError::InvalidEncoding("PAX column exceeds 4 GiB"))?;
                col_lens.push(clen);
            }

            out.extend_from_slice(&tid.to_le_bytes());
            out.extend_from_slice(&row_count.to_le_bytes());
            out.extend_from_slice(&num_cols.to_le_bytes());
            for clen in &col_lens {
                out.extend_from_slice(&clen.to_le_bytes());
            }
            out.extend_from_slice(&col_payloads);
        }

        for (tid, schema) in used_schemas {
            self.schemas.entry(tid).or_insert(schema);
        }
        Ok(true)
    }

    fn flush_current_block(&mut self) -> Result<(), SstError> {
        if self.block_entries == 0 {
            return Ok(());
        }
        let num_rows = u16::try_from(self.block_entries)
            .map_err(|_| SstError::InvalidEncoding("block row count exceeds u16::MAX"))?;
        let offset = self.buf.len() as u64;
        let last_key = self.block_prev_key.clone();

        for off in &self.block_restarts {
            self.block_keys.extend_from_slice(&off.to_le_bytes());
        }
        let num_restarts = u32::try_from(self.block_restarts.len())
            .map_err(|_| SstError::InvalidEncoding("restart count exceeds u32"))?;
        self.block_keys
            .extend_from_slice(&num_restarts.to_le_bytes());

        let key_section_len = u32::try_from(self.block_keys.len())
            .map_err(|_| SstError::InvalidEncoding("key section exceeds 4 GiB"))?;

        let mut raw = Vec::with_capacity(7 + self.block_keys.len() + self.block_val_buf.len() + 16);
        raw.extend_from_slice(&num_rows.to_le_bytes());
        raw.push(BlockKind::RawKv as u8);
        raw.extend_from_slice(&key_section_len.to_le_bytes());
        raw.extend_from_slice(&self.block_keys);
        encode_tombstone_header(&self.block_is_live, &mut raw);
        let value_payload_start = raw.len();

        let wrote_pax = if let Some(rc) = self.row_codec.clone() {
            let ok = self.try_encode_pax_value_section(rc.as_ref(), &mut raw)?;
            if !ok {
                raw.truncate(value_payload_start);
            }
            ok
        } else {
            false
        };

        if wrote_pax {
            raw[2] = BlockKind::ColumnarPax as u8;
        } else if !self.block_val_ranges.is_empty() {
            let mut live_vals = Vec::with_capacity(self.block_val_ranges.len());
            for &(vs, ve) in &self.block_val_ranges {
                live_vals.push(Some(ColumnValue::Blob(&self.block_val_buf[vs..ve])));
            }
            encode_column(ColumnType::Blob, &live_vals, &mut raw)?;
        }

        encode_framed_block(&raw, self.codec, &mut self.buf)?;
        let len = u32::try_from(self.buf.len() as u64 - offset)
            .map_err(|_| SstError::InvalidEncoding("encoded block exceeds 4 GiB"))?;
        self.pending_index_entry = Some((last_key, offset, len));
        self.block_keys.clear();
        self.block_restarts.clear();
        self.block_prev_key.clear();
        self.block_entries = 0;
        self.block_is_live.clear();
        self.block_live_key_buf.clear();
        self.block_live_key_ranges.clear();
        self.block_val_buf.clear();
        self.block_val_ranges.clear();
        Ok(())
    }

    /// Finalize the SSTable, appending the index block (with schemas), Bloom filter,
    /// and 64-byte footer.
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

        let schema_list: Vec<TableSchema> = self.schemas.into_values().collect();
        let index_off = self.buf.len() as u64;
        SstIndex::try_encode_into_compressed_with_schemas(
            &self.index_entries,
            &schema_list,
            self.codec,
            &mut self.buf,
        )?;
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

        let min_key = self
            .min_key
            .ok_or(SstError::InvalidEncoding("non-empty SSTable missing min_key"))?;
        Ok(SstBuildResult {
            bytes: self.buf,
            footer,
            min_key,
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
