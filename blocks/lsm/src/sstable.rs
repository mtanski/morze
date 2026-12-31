//! Immutable MZST v3 SSTable builder and sans-IO decoder (Ressi PAX columnar format).
//!
//! Format v3 features:
//! - Prefix-delta key section with unsigned LEB128 varints and restart points
//!   every [`RESTART_INTERVAL`] entries, separated from the value section by
//!   `key_section_len: u32 LE` for O(1) slicing.
//! - 3-mode dense-packed tombstone header (`AllPresent` = all live, `AllNull` = all
//!   tombstone, `Bitmap` = bit `i = 1` live).
//! - `BlockKind::RawKv`: single dense-packed `ColumnType::Blob` column via `column_codec`.
//! - `BlockKind::ColumnarPax`: RLE `table_id` stream + per-table column directory +
//!   typed column payloads via `column_codec`, enabling O(1) skip of unprojected columns.
//! - Per-block compression (`None`, `Lz4`, or `Zstd`) with automatic fallback to
//!   `None` when compression does not shrink the block.
//! - Shortest-separator keys and deduplicated [`TableSchema`] list in [`SstIndex`].

#[path = "sstable_builder.rs"]
mod builder;

pub use builder::{IndexEntry, SstBuildResult, SstBuilder, SstFooter, SstIndex};

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt;
use std::ops::Bound;
use std::sync::Arc;

use crc32fast::Hasher as Crc32Hasher;

use crate::bloom::BloomError;
use crate::column_codec::{
    count_present, decode_blob_column_flat, decode_column, decode_column_value, dense_index,
    encode_column, get_varint_usize, is_present, null_bitmap_len, read_and_validate_bitmap,
    ColumnType, ColumnValue, NullMode, OwnedColumnValue, RowCodec, TableSchema, MAX_SCHEMA_COLUMNS,
};

/// Magic bytes identifying an MZST SSTable footer.
pub const SST_MAGIC: [u8; 4] = *b"MZST";

/// Current on-disk SSTable format version.
pub const SST_VERSION: u16 = 3;

/// Fixed footer size in bytes.
pub const SST_FOOTER_SIZE: usize = 64;

/// Default target uncompressed data block size (32 KiB).
pub const DEFAULT_BLOCK_SIZE: usize = 32 * 1024;

/// Number of entries between prefix-delta restart points.
pub const RESTART_INTERVAL: usize = 16;

/// Upper bound on uncompressed block size accepted during decode (64 MiB).
pub const MAX_DECOMPRESSED_BLOCK_BYTES: usize = 64 * 1024 * 1024;

/// Data block layout kind stored in the 7-byte MZST v3 block header.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockKind {
    /// Single dense-packed `ColumnType::Blob` column storing arbitrary raw bytes.
    RawKv = 0,
    /// Interleaved Ressi PAX columnar layout grouped by `table_id`.
    ColumnarPax = 1,
}

impl BlockKind {
    /// Decode a block kind tag byte.
    #[inline]
    pub fn from_tag(tag: u8) -> Result<Self, SstError> {
        match tag {
            0 => Ok(BlockKind::RawKv),
            1 => Ok(BlockKind::ColumnarPax),
            _ => Err(SstError::InvalidEncoding("unknown block kind tag")),
        }
    }
}

/// Per-block compression codec stored as a 1-byte tag before each block payload.
#[repr(u8)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CompressionCodec {
    /// Raw uncompressed bytes.
    #[default]
    None = 0,
    /// Pure-Rust LZ4 block compression via `lz4_flex`.
    Lz4 = 1,
    /// Zstd block compression via `zstd`.
    Zstd = 2,
}

impl CompressionCodec {
    /// Decode a compression codec tag byte.
    pub fn from_tag(tag: u8) -> Result<Self, SstError> {
        match tag {
            0 => Ok(CompressionCodec::None),
            1 => Ok(CompressionCodec::Lz4),
            2 => Ok(CompressionCodec::Zstd),
            _ => Err(SstError::InvalidEncoding("unknown compression codec tag")),
        }
    }
}

/// Entry stored inside a MemTable or SSTable data block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValueEntry {
    /// Live key-value binding.
    Put(Vec<u8>),
    /// Deletion marker shadowing older levels.
    Tombstone,
}

impl ValueEntry {
    /// Return a borrowed view of this entry with zero allocation.
    #[inline]
    pub fn as_ref(&self) -> ValueEntryRef<'_> {
        match self {
            ValueEntry::Put(v) => ValueEntryRef::Put(v.as_slice()),
            ValueEntry::Tombstone => ValueEntryRef::Tombstone,
        }
    }
}

/// Borrowed counterpart of [`ValueEntry`] used for zero-copy SSTable building.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueEntryRef<'a> {
    /// Live key-value binding.
    Put(&'a [u8]),
    /// Deletion marker shadowing older levels.
    Tombstone,
}

impl<'a> ValueEntryRef<'a> {
    /// Convert this borrowed entry into an owned [`ValueEntry`].
    #[inline]
    pub fn to_owned_entry(self) -> ValueEntry {
        match self {
            ValueEntryRef::Put(v) => ValueEntry::Put(v.to_vec()),
            ValueEntryRef::Tombstone => ValueEntry::Tombstone,
        }
    }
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
        /// Recomputed checksum.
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
                write!(
                    f,
                    "SSTable CRC32 mismatch: expected {:#010x}, actual {:#010x}",
                    expected, actual
                )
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
pub(crate) fn crc32(data: &[u8]) -> u32 {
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

fn encode_lz4_or_raw(raw: &[u8], uncomp_len: u32, out: &mut Vec<u8>) {
    let compressed = lz4_flex::compress(raw);
    if compressed.len() < raw.len() {
        out.push(CompressionCodec::Lz4 as u8);
        out.extend_from_slice(&uncomp_len.to_le_bytes());
        out.extend_from_slice(&compressed);
    } else {
        out.push(CompressionCodec::None as u8);
        out.extend_from_slice(&uncomp_len.to_le_bytes());
        out.extend_from_slice(raw);
    }
}

/// Compress `raw` with `codec`, prepend `[codec: u8][uncomp_len: u32 LE]`, and
/// append a CRC32 trailer covering the tag, length, and body bytes.
pub(crate) fn encode_framed_block(
    raw: &[u8],
    codec: CompressionCodec,
    out: &mut Vec<u8>,
) -> Result<(), SstError> {
    let start = out.len();
    let uncomp_len = u32::try_from(raw.len())
        .map_err(|_| SstError::InvalidEncoding("block exceeds 4 GiB"))?;
    match codec {
        CompressionCodec::Lz4 => {
            encode_lz4_or_raw(raw, uncomp_len, out);
        }
        CompressionCodec::Zstd => {
            if let Ok(compressed) = zstd::bulk::compress(raw, 3) {
                if compressed.len() < raw.len() {
                    out.push(CompressionCodec::Zstd as u8);
                    out.extend_from_slice(&uncomp_len.to_le_bytes());
                    out.extend_from_slice(&compressed);
                } else {
                    out.push(CompressionCodec::None as u8);
                    out.extend_from_slice(&uncomp_len.to_le_bytes());
                    out.extend_from_slice(raw);
                }
            } else {
                out.push(CompressionCodec::None as u8);
                out.extend_from_slice(&uncomp_len.to_le_bytes());
                out.extend_from_slice(raw);
            }
        }
        CompressionCodec::None => {
            out.push(CompressionCodec::None as u8);
            out.extend_from_slice(&uncomp_len.to_le_bytes());
            out.extend_from_slice(raw);
        }
    }
    let sum = crc32(&out[start..]);
    out.extend_from_slice(&sum.to_le_bytes());
    Ok(())
}

/// Verify CRC32 trailer, parse `[codec: u8][uncomp_len: u32 LE]`, and decompress.
pub(crate) fn decode_framed_block(bytes: &[u8]) -> Result<Vec<u8>, SstError> {
    let payload = verify_crc_trailer(bytes)?;
    if payload.len() < 5 {
        return Err(SstError::Truncated);
    }
    let codec = CompressionCodec::from_tag(payload[0])?;
    let uncomp_len = u32::from_le_bytes([payload[1], payload[2], payload[3], payload[4]]) as usize;
    if uncomp_len > MAX_DECOMPRESSED_BLOCK_BYTES {
        return Err(SstError::InvalidEncoding(
            "uncompressed block size exceeds limit",
        ));
    }
    let body = &payload[5..];
    match codec {
        CompressionCodec::None => {
            if body.len() != uncomp_len {
                return Err(SstError::InvalidEncoding(
                    "uncompressed block length mismatch",
                ));
            }
            Ok(body.to_vec())
        }
        CompressionCodec::Lz4 => {
            let max_possible = body.len().saturating_mul(300).max(4096);
            if uncomp_len > max_possible {
                return Err(SstError::InvalidEncoding(
                    "lz4 uncompressed size exceeds ratio limit",
                ));
            }
            let decompressed = lz4_flex::decompress(body, uncomp_len)
                .map_err(|_| SstError::InvalidEncoding("lz4 decompress failed"))?;
            if decompressed.len() != uncomp_len {
                return Err(SstError::InvalidEncoding("lz4 output length mismatch"));
            }
            Ok(decompressed)
        }
        CompressionCodec::Zstd => {
            use std::io::Read;
            let decoder = zstd::stream::read::Decoder::new(body)
                .map_err(|_| SstError::InvalidEncoding("zstd decompress failed"))?;
            let mut decompressed = Vec::with_capacity(body.len().min(uncomp_len));
            decoder
                .take((uncomp_len as u64).saturating_add(1))
                .read_to_end(&mut decompressed)
                .map_err(|_| SstError::InvalidEncoding("zstd decompress failed"))?;
            if decompressed.len() != uncomp_len {
                return Err(SstError::InvalidEncoding("zstd output length mismatch"));
            }
            Ok(decompressed)
        }
    }
}

#[inline]
pub(crate) fn put_varint(mut val: u64, out: &mut Vec<u8>) {
    while val >= 0x80 {
        out.push(((val as u8) & 0x7f) | 0x80);
        val >>= 7;
    }
    out.push(val as u8);
}

#[inline]
pub(crate) fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
    let limit = a.len().min(b.len());
    let mut i = 0;
    while i < limit && a[i] == b[i] {
        i += 1;
    }
    i
}

/// Compute the shortest byte string `sep` satisfying `a <= sep < b` when `a < b`.
///
/// Used for compact [`SstIndex`] separator keys between adjacent data blocks.
pub fn find_shortest_separator(a: &[u8], b: &[u8]) -> Vec<u8> {
    let min_len = a.len().min(b.len());
    let mut diff = 0usize;
    while diff < min_len && a[diff] == b[diff] {
        diff += 1;
    }
    if diff >= min_len {
        return a.to_vec();
    }
    let byte_a = a[diff];
    if byte_a < u8::MAX && byte_a + 1 < b[diff] {
        let mut sep = a[..=diff].to_vec();
        sep[diff] = byte_a + 1;
        return sep;
    }
    a.to_vec()
}

/// Decode a prefix-delta key entry `(shared_len, unshared_key, next_cursor)`.
#[inline]
fn decode_key_entry(data: &[u8], mut cursor: usize) -> Result<(usize, &[u8], usize), SstError> {
    let shared_len = get_varint_usize(data, &mut cursor)?;
    let unshared_len = get_varint_usize(data, &mut cursor)?;
    let key_end = cursor
        .checked_add(unshared_len)
        .ok_or(SstError::InvalidEncoding("key length overflow"))?;
    if key_end > data.len() {
        return Err(SstError::Truncated);
    }
    Ok((shared_len, &data[cursor..key_end], key_end))
}

/// Parsed per-table directory inside a [`BlockKind::ColumnarPax`] block.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PaxTableMeta {
    table_id: u16,
    row_count: u16,
    /// Byte ranges `(start, end)` within `SstBlock::value_section` for each column.
    col_ranges: Vec<(usize, usize)>,
}

/// Lightweight parsed metadata for a [`BlockKind::ColumnarPax`] value section.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PaxBlockMeta {
    /// RLE-encoded `(table_id, run_len)` stream covering the `live_count` live rows.
    runs: Vec<(u16, u32)>,
    /// Sorted distinct tables with their column directory byte ranges.
    tables: Vec<PaxTableMeta>,
}

impl PaxBlockMeta {
    fn parse(value_section: &[u8], payload_off: usize, live_count: usize) -> Result<Self, SstError> {
        let mut cursor = payload_off;
        let num_runs = get_varint_usize(value_section, &mut cursor)?;
        let mut runs = Vec::new();
        let mut table_counts: BTreeMap<u16, u32> = BTreeMap::new();
        let mut total_rows = 0usize;

        for _ in 0..num_runs {
            let end_tid = cursor
                .checked_add(2)
                .ok_or(SstError::InvalidEncoding("table_id run offset overflow"))?;
            let tid_slice = value_section
                .get(cursor..end_tid)
                .ok_or(SstError::Truncated)?;
            let table_id = u16::from_le_bytes([tid_slice[0], tid_slice[1]]);
            cursor = end_tid;
            let run_len_usize = get_varint_usize(value_section, &mut cursor)?;
            if run_len_usize == 0 {
                return Err(SstError::InvalidEncoding("zero-length table_id RLE run"));
            }
            let run_len = u32::try_from(run_len_usize)
                .map_err(|_| SstError::InvalidEncoding("table_id run length overflows u32"))?;
            total_rows = total_rows
                .checked_add(run_len_usize)
                .ok_or(SstError::InvalidEncoding("table_id RLE total overflow"))?;
            if total_rows > live_count {
                return Err(SstError::InvalidEncoding(
                    "table_id RLE total exceeds live row count",
                ));
            }
            let entry = table_counts.entry(table_id).or_insert(0);
            *entry = entry
                .checked_add(run_len)
                .ok_or(SstError::InvalidEncoding("table row count overflow"))?;
            runs.push((table_id, run_len));
        }
        if total_rows != live_count {
            return Err(SstError::InvalidEncoding(
                "table_id RLE total mismatches live row count",
            ));
        }

        let num_tables_end = cursor
            .checked_add(2)
            .ok_or(SstError::InvalidEncoding("num_tables offset overflow"))?;
        let nt_slice = value_section
            .get(cursor..num_tables_end)
            .ok_or(SstError::Truncated)?;
        let num_tables = u16::from_le_bytes([nt_slice[0], nt_slice[1]]) as usize;
        cursor = num_tables_end;
        if num_tables != table_counts.len() {
            return Err(SstError::InvalidEncoding(
                "PAX num_tables does not match distinct table_ids in RLE stream",
            ));
        }

        let mut tables = Vec::with_capacity(num_tables);
        let mut prev_tid: Option<u16> = None;
        for _ in 0..num_tables {
            let hdr_end = cursor
                .checked_add(6)
                .ok_or(SstError::InvalidEncoding("PAX table header overflow"))?;
            let hdr = value_section
                .get(cursor..hdr_end)
                .ok_or(SstError::Truncated)?;
            cursor = hdr_end;

            let table_id = u16::from_le_bytes([hdr[0], hdr[1]]);
            let row_count = u16::from_le_bytes([hdr[2], hdr[3]]);
            let num_cols = u16::from_le_bytes([hdr[4], hdr[5]]) as usize;

            if let Some(prev) = prev_tid {
                if table_id <= prev {
                    return Err(SstError::InvalidEncoding(
                        "PAX table_ids must be strictly ascending",
                    ));
                }
            }
            prev_tid = Some(table_id);

            let expected_rows = table_counts
                .get(&table_id)
                .copied()
                .ok_or(SstError::InvalidEncoding(
                    "PAX table_id absent from RLE stream",
                ))?;
            if u32::from(row_count) != expected_rows || row_count == 0 {
                return Err(SstError::InvalidEncoding(
                    "PAX table row_count mismatches RLE stream",
                ));
            }
            if num_cols > MAX_SCHEMA_COLUMNS {
                return Err(SstError::InvalidEncoding("PAX num_cols exceeds limit"));
            }

            let dir_bytes = num_cols
                .checked_mul(4)
                .ok_or(SstError::InvalidEncoding("PAX column dir overflow"))?;
            let dir_end = cursor
                .checked_add(dir_bytes)
                .ok_or(SstError::InvalidEncoding("PAX column dir overflow"))?;
            let dir_slice = value_section
                .get(cursor..dir_end)
                .ok_or(SstError::Truncated)?;
            cursor = dir_end;

            let mut col_ranges = Vec::with_capacity(num_cols);
            for i in 0..num_cols {
                let p = i * 4;
                let col_len = u32::from_le_bytes([
                    dir_slice[p],
                    dir_slice[p + 1],
                    dir_slice[p + 2],
                    dir_slice[p + 3],
                ]) as usize;
                let col_end = cursor
                    .checked_add(col_len)
                    .ok_or(SstError::InvalidEncoding("PAX column payload overflow"))?;
                if col_end > value_section.len() {
                    return Err(SstError::Truncated);
                }
                col_ranges.push((cursor, col_end));
                cursor = col_end;
            }

            tables.push(PaxTableMeta {
                table_id,
                row_count,
                col_ranges,
            });
        }

        if cursor != value_section.len() {
            return Err(SstError::InvalidEncoding(
                "unexpected trailing bytes in PAX value section",
            ));
        }

        Ok(Self { runs, tables })
    }

    /// Map a `live_idx` (0..live_count) to `(table_id, table_row_idx)`.
    fn locate_live_row(&self, live_idx: usize) -> Option<(u16, usize)> {
        let mut live_pos = 0usize;
        let mut seen: BTreeMap<u16, usize> = BTreeMap::new();
        for &(tid, run_len) in &self.runs {
            let len = run_len as usize;
            let prior = *seen.get(&tid).unwrap_or(&0);
            if live_idx < live_pos + len {
                return Some((tid, prior + (live_idx - live_pos)));
            }
            live_pos += len;
            seen.insert(tid, prior + len);
        }
        None
    }

    fn find_table(&self, table_id: u16) -> Option<&PaxTableMeta> {
        let idx = self
            .tables
            .binary_search_by_key(&table_id, |t| t.table_id)
            .ok()?;
        self.tables.get(idx)
    }
}

/// Flat zero-copy decoded MZST v3 SSTable data block backed by contiguous `Arc<[u8]>` buffers.
///
/// Keys are prefix-delta encoded with restart points every [`RESTART_INTERVAL`] entries.
/// Values are stored either as a single dense-packed `Blob` column (`RawKv`) or as
/// per-table typed PAX columns (`ColumnarPax`).
#[derive(Clone)]
pub struct SstBlock {
    key_data: Arc<[u8]>,
    restarts: Arc<[u32]>,
    value_section: Arc<[u8]>,
    block_kind: BlockKind,
    num_rows: u16,
    tomb_mode: NullMode,
    /// Dense-packed tombstone bitmap (`<= 32` bytes for `MAX_BLOCK_ROWS = 256`) when
    /// `tomb_mode == NullMode::Bitmap`; empty otherwise.
    tomb_bitmap: Arc<[u8]>,
    /// Flat concatenated decoded values for `RawKv` (empty for `ColumnarPax`, which
    /// decodes lazily per row or per iterator).
    decoded_values: Option<Arc<[u8]>>,
    /// Prefix-sum byte offsets of length `live_count + 1` into `decoded_values`.
    decoded_offsets: Option<Arc<[u32]>>,
    pax_meta: Option<Arc<PaxBlockMeta>>,
    /// Schema-on-read descriptors copied from [`SstIndex::schemas`] and sorted by `table_id`.
    pax_schemas: Arc<[TableSchema]>,
    /// Optional codec for lazy `ColumnarPax` row re-encoding.
    pax_codec: Option<Arc<dyn RowCodec>>,
}

impl fmt::Debug for SstBlock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SstBlock")
            .field("key_data_len", &self.key_data.len())
            .field("restarts_len", &self.restarts.len())
            .field("value_section_len", &self.value_section.len())
            .field("block_kind", &self.block_kind)
            .field("num_rows", &self.num_rows)
            .field("tomb_mode", &self.tomb_mode)
            .field("tomb_bitmap_len", &self.tomb_bitmap.len())
            .field("has_decoded_values", &self.decoded_values.is_some())
            .field("pax_meta", &self.pax_meta)
            .field("pax_schemas", &self.pax_schemas)
            .field("has_pax_codec", &self.pax_codec.is_some())
            .finish()
    }
}

impl PartialEq for SstBlock {
    fn eq(&self, other: &Self) -> bool {
        self.key_data == other.key_data
            && self.restarts == other.restarts
            && self.value_section == other.value_section
            && self.block_kind == other.block_kind
            && self.num_rows == other.num_rows
            && self.tomb_mode == other.tomb_mode
            && self.tomb_bitmap == other.tomb_bitmap
            && self.decoded_values == other.decoded_values
            && self.decoded_offsets == other.decoded_offsets
            && self.pax_meta == other.pax_meta
            && self.pax_schemas == other.pax_schemas
    }
}

impl Eq for SstBlock {}

/// Forward iterator over a flat [`SstBlock`].
pub struct SstBlockIter<'a> {
    block: &'a SstBlock,
    cursor: usize,
    idx: u32,
    key_buf: Vec<u8>,
    /// Block-local materialized PAX rows, lazily populated on first live row access
    /// so full-block iteration decodes each column once and frees on drop.
    pax_cache: Option<(Vec<u8>, Vec<u32>)>,
}

impl<'a> SstBlockIter<'a> {
    /// Advance and return a borrowed view `(&key_buf, Option<&val>)` reusing `key_buf`.
    ///
    /// For `ColumnarPax` blocks decoded without a [`RowCodec`], live entries yield `None`
    /// (prefer [`SstBlock::decode_with_codec`], [`SstBlock::decode_with_codec_and_schemas`],
    /// or [`SstBlock::get_projected`]).
    pub fn next_borrowed(&mut self) -> Option<(&[u8], Option<&[u8]>)> {
        if self.idx >= u32::from(self.block.num_rows) {
            return None;
        }
        let (shared, unshared, next_cur) =
            decode_key_entry(&self.block.key_data, self.cursor).ok()?;
        if shared > self.key_buf.len() {
            return None;
        }
        self.key_buf.truncate(shared);
        self.key_buf.extend_from_slice(unshared);
        let row_idx = self.idx as usize;
        self.cursor = next_cur;
        self.idx += 1;
        let val_opt = if let Some(vals) = self.block.decoded_values.as_ref() {
            self.block.live_index_for_row(row_idx).and_then(|live_idx| {
                let offsets = self.block.decoded_offsets.as_ref()?;
                let start = *offsets.get(live_idx)? as usize;
                let end = *offsets.get(live_idx + 1)? as usize;
                vals.get(start..end)
            })
        } else if self.block.block_kind == BlockKind::ColumnarPax {
            if let Some(live_idx) = self.block.live_index_for_row(row_idx) {
                if self.pax_cache.is_none() {
                    self.pax_cache = self.block.materialize_pax_block().ok();
                }
                self.pax_cache.as_ref().and_then(|(vals, offs)| {
                    let start = *offs.get(live_idx)? as usize;
                    let end = *offs.get(live_idx + 1)? as usize;
                    vals.get(start..end)
                })
            } else {
                None
            }
        } else {
            None
        };
        Some((&self.key_buf, val_opt))
    }

    /// Advance and return an owned `(Vec<u8>, ValueEntry)`.
    pub fn next_entry(&mut self) -> Option<(Vec<u8>, ValueEntry)> {
        let (k, v_opt) = self.next_borrowed()?;
        let entry = match v_opt {
            Some(val) => ValueEntry::Put(val.to_vec()),
            None => ValueEntry::Tombstone,
        };
        Some((k.to_vec(), entry))
    }
}

impl<'a> Iterator for SstBlockIter<'a> {
    type Item = (Vec<u8>, ValueEntry);

    fn next(&mut self) -> Option<Self::Item> {
        self.next_entry()
    }
}

impl SstBlock {
    /// Number of entries (live + tombstones) in this block.
    #[inline]
    pub fn num_entries(&self) -> u32 {
        u32::from(self.num_rows)
    }

    /// Return the block's storage kind (`RawKv` or `ColumnarPax`).
    #[inline]
    pub fn block_kind(&self) -> BlockKind {
        self.block_kind
    }

    /// Return `true` if the block contains zero entries.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.num_rows == 0
    }

    /// Estimated heap memory footprint in bytes (used for byte-weighted caching).
    #[inline]
    pub fn estimated_bytes(&self) -> usize {
        let val_extra = self.decoded_values.as_ref().map_or(0, |v| v.len())
            + self
                .decoded_offsets
                .as_ref()
                .map_or(0, |o| o.len() * std::mem::size_of::<u32>());
        let schema_extra = self
            .pax_schemas
            .iter()
            .map(|s| std::mem::size_of::<TableSchema>() + s.columns.len())
            .sum::<usize>();
        self.key_data.len()
            + self.restarts.len() * std::mem::size_of::<u32>()
            + self.value_section.len()
            + self.tomb_bitmap.len()
            + val_extra
            + schema_extra
            + std::mem::size_of::<Self>()
    }

    /// Raw contiguous key-section entry bytes (for inspection/diagnostics).
    #[inline]
    pub fn raw_data(&self) -> &[u8] {
        &self.key_data
    }

    /// Contiguous decoded live value bytes (when materialized).
    #[inline]
    pub(crate) fn decoded_values(&self) -> &[u8] {
        self.decoded_values.as_deref().unwrap_or(&[])
    }

    /// Restart offset table into [`Self::raw_data`].
    #[inline]
    pub fn restart_offsets(&self) -> &[u32] {
        &self.restarts
    }

    #[inline]
    fn tomb_bitmap(&self) -> &[u8] {
        if self.tomb_mode == NullMode::Bitmap {
            &self.tomb_bitmap
        } else {
            &[]
        }
    }

    #[inline]
    pub(crate) fn live_index_for_row(&self, row_idx: usize) -> Option<usize> {
        match self.tomb_mode {
            NullMode::AllPresent => Some(row_idx),
            NullMode::AllNull => None,
            NullMode::Bitmap => {
                let bmap = self.tomb_bitmap();
                if is_present(bmap, row_idx) {
                    Some(dense_index(bmap, row_idx))
                } else {
                    None
                }
            }
        }
    }

    #[inline]
    fn value_range_for_row(&self, row_idx: usize) -> Option<(usize, usize)> {
        let live_idx = self.live_index_for_row(row_idx)?;
        let offsets = self.decoded_offsets.as_ref()?;
        let start = *offsets.get(live_idx)? as usize;
        let end = *offsets.get(live_idx + 1)? as usize;
        Some((start, end))
    }

    #[inline]
    fn value_slice_for_row(&self, row_idx: usize) -> Option<&[u8]> {
        let (start, end) = self.value_range_for_row(row_idx)?;
        self.decoded_values.as_ref()?.get(start..end)
    }

    /// Forward iterator over all entries in sorted order.
    #[inline]
    pub fn iter(&self) -> SstBlockIter<'_> {
        SstBlockIter {
            block: self,
            cursor: 0,
            idx: 0,
            key_buf: Vec::new(),
            pax_cache: None,
        }
    }

    /// Decode a single entry at `(cursor, idx)`, updating `key_buf` in place.
    /// Returns `(next_cursor, val_opt)` on success.
    pub fn decode_entry_at(
        &self,
        cursor: usize,
        idx: u32,
        key_buf: &mut Vec<u8>,
    ) -> Option<(usize, Option<&[u8]>)> {
        if idx >= u32::from(self.num_rows) {
            return None;
        }
        let (shared, unshared, next_cur) = decode_key_entry(&self.key_data, cursor).ok()?;
        if shared > key_buf.len() {
            return None;
        }
        key_buf.truncate(shared);
        key_buf.extend_from_slice(unshared);
        let val_opt = self.value_slice_for_row(idx as usize);
        Some((next_cur, val_opt))
    }

    /// Decode a single entry at `(cursor, idx)`, updating `key_buf` in place
    /// and returning `(next_cursor, value_byte_range)` into [`Self::decoded_values`].
    pub(crate) fn decode_entry_offsets_at(
        &self,
        cursor: usize,
        idx: u32,
        key_buf: &mut Vec<u8>,
    ) -> Option<(usize, Option<(usize, usize)>)> {
        if idx >= u32::from(self.num_rows) {
            return None;
        }
        let (shared, unshared, next_cur) = decode_key_entry(&self.key_data, cursor).ok()?;
        if shared > key_buf.len() {
            return None;
        }
        key_buf.truncate(shared);
        key_buf.extend_from_slice(unshared);
        let val_range = self.value_range_for_row(idx as usize);
        Some((next_cur, val_range))
    }

    /// Materialize all entries into a `Vec` (intended for tests and diagnostics).
    pub fn to_entries(&self) -> Vec<(Vec<u8>, ValueEntry)> {
        self.iter().collect()
    }

    #[inline]
    fn key_at_restart(&self, restart_idx: usize) -> Option<&[u8]> {
        let off = *self.restarts.get(restart_idx)? as usize;
        let (shared, unshared, _) = decode_key_entry(&self.key_data, off).ok()?;
        if shared != 0 {
            return None;
        }
        Some(unshared)
    }

    fn find_restart_for_key(&self, key: &[u8]) -> usize {
        let n = self.restarts.len();
        if n <= 1 {
            return 0;
        }
        let mut left = 0usize;
        let mut right = n - 1;
        while left < right {
            let mid = (left + right).div_ceil(2);
            match self.key_at_restart(mid) {
                Some(rk) if rk <= key => left = mid,
                _ => right = mid - 1,
            }
        }
        left
    }

    fn find_row_index(&self, key: &[u8], key_buf: &mut Vec<u8>) -> Option<usize> {
        if self.num_rows == 0 || self.restarts.is_empty() {
            return None;
        }
        let r_idx = self.find_restart_for_key(key);
        let mut cursor = self.restarts[r_idx] as usize;
        let mut row_idx = r_idx * RESTART_INTERVAL;
        let end_cursor = self.key_data.len();
        key_buf.clear();

        while cursor < end_cursor && row_idx < self.num_rows as usize {
            let (shared, unshared, next_cur) = decode_key_entry(&self.key_data, cursor).ok()?;
            if shared > key_buf.len() {
                return None;
            }
            key_buf.truncate(shared);
            key_buf.extend_from_slice(unshared);
            match key_buf.as_slice().cmp(key) {
                Ordering::Equal => return Some(row_idx),
                Ordering::Greater => return None,
                Ordering::Less => {}
            }
            cursor = next_cur;
            row_idx += 1;
        }
        None
    }

    /// Look up the [`TableSchema`] for `table_id`, preferring the block's embedded
    /// `pax_schemas` (schema-on-read) and falling back to `codec.schema(table_id)`
    /// only when `pax_schemas` is empty.
    fn resolve_schema<'a>(
        &'a self,
        table_id: u16,
        codec: &'a dyn RowCodec,
    ) -> Result<&'a TableSchema, SstError> {
        if !self.pax_schemas.is_empty() {
            let idx = self
                .pax_schemas
                .binary_search_by_key(&table_id, |s| s.table_id)
                .map_err(|_| SstError::InvalidEncoding("schema missing for PAX table_id"))?;
            return Ok(&self.pax_schemas[idx]);
        }
        codec
            .schema(table_id)
            .ok_or(SstError::InvalidEncoding("schema missing for PAX table_id"))
    }

    /// Lazily decode a single row in a [`BlockKind::ColumnarPax`] block into `val_out`.
    ///
    /// Returns:
    /// - `None` if `row_idx` is a tombstone.
    /// - `Some(true)` if the live row was decoded into `val_out` (clearing `val_out` first).
    /// - `Some(false)` on decode error or missing codec/schema.
    pub fn decode_pax_row_into(&self, row_idx: usize, val_out: &mut Vec<u8>) -> Option<bool> {
        let live_idx = self.live_index_for_row(row_idx)?;
        let pax = self.pax_meta.as_ref()?;
        let codec = self.pax_codec.as_ref()?;
        let (table_id, table_row_idx) = pax.locate_live_row(live_idx)?;
        let table = pax.find_table(table_id)?;
        let schema = self.resolve_schema(table_id, codec.as_ref()).ok()?;
        if schema.columns.len() != table.col_ranges.len() {
            return Some(false);
        }
        let mut owned_cols = Vec::with_capacity(table.col_ranges.len());
        for (c, &(col_start, col_end)) in table.col_ranges.iter().enumerate() {
            let col_slice = &self.value_section[col_start..col_end];
            let val = match decode_column_value(
                col_slice,
                schema.columns[c],
                table.row_count as usize,
                table_row_idx,
            ) {
                Ok(v) => v,
                Err(_) => return Some(false),
            };
            owned_cols.push(val);
        }
        let row_cols: Vec<Option<ColumnValue<'_>>> = owned_cols
            .iter()
            .map(|opt| opt.as_ref().map(|ov| ov.as_borrowed()))
            .collect();
        val_out.clear();
        if codec.encode_row_with_schema(schema, &row_cols, val_out).is_err() {
            val_out.clear();
            return Some(false);
        }
        Some(true)
    }

    /// Materialize all live rows of a [`BlockKind::ColumnarPax`] block into flat
    /// `(vals, offs)` buffers using `pax_schemas` (when present) and `pax_codec`.
    pub(crate) fn materialize_pax_block(&self) -> Result<(Vec<u8>, Vec<u32>), SstError> {
        let pax = self
            .pax_meta
            .as_ref()
            .ok_or(SstError::InvalidEncoding("missing PAX metadata"))?;
        let codec = self
            .pax_codec
            .as_ref()
            .ok_or(SstError::InvalidEncoding("missing PAX row codec"))?;
        let live_count = match self.tomb_mode {
            NullMode::AllPresent => self.num_rows as usize,
            NullMode::AllNull => 0usize,
            NullMode::Bitmap => count_present(&self.tomb_bitmap),
        };
        materialize_pax_rows(
            &self.value_section,
            pax,
            live_count,
            &self.pax_schemas,
            codec.as_ref(),
        )
    }

    /// Zero-copy borrowed lookup for `key` on `RawKv` blocks, reusing `key_buf` for
    /// prefix reconstruction.
    ///
    /// For `ColumnarPax` blocks (which are decoded lazily), prefer [`Self::get_into_buf`]
    /// or [`Self::get_projected`].
    pub fn get_into<'a>(&'a self, key: &[u8], key_buf: &mut Vec<u8>) -> Option<Option<&'a [u8]>> {
        let row_idx = self.find_row_index(key, key_buf)?;
        Some(self.value_slice_for_row(row_idx))
    }

    #[inline]
    fn write_row_into_buf(&self, row_idx: usize, val_buf: &mut Vec<u8>) -> bool {
        if let Some(vals) = self.decoded_values.as_ref() {
            let Some(live_idx) = self.live_index_for_row(row_idx) else {
                return false;
            };
            let Some(offsets) = self.decoded_offsets.as_ref() else {
                return false;
            };
            let (Some(&s), Some(&e)) = (offsets.get(live_idx), offsets.get(live_idx + 1)) else {
                return false;
            };
            if let Some(slice) = vals.get(s as usize..e as usize) {
                val_buf.clear();
                val_buf.extend_from_slice(slice);
                return true;
            }
            return false;
        }
        if self.block_kind == BlockKind::ColumnarPax {
            return matches!(self.decode_pax_row_into(row_idx, val_buf), Some(true));
        }
        false
    }

    /// Lookup `key` into reusable `key_buf` and `val_buf` buffers.
    ///
    /// Returns:
    /// - `Some(true)`: live row written into `val_buf`.
    /// - `Some(false)`: tombstone (or undecodable PAX row without codec/schema).
    /// - `None`: key not found in this block.
    pub fn get_into_buf(
        &self,
        key: &[u8],
        key_buf: &mut Vec<u8>,
        val_buf: &mut Vec<u8>,
    ) -> Option<bool> {
        let row_idx = self.find_row_index(key, key_buf)?;
        Some(self.write_row_into_buf(row_idx, val_buf))
    }

    /// Binary-search restart points and scan for `key` inside this block.
    pub fn get(&self, key: &[u8]) -> Option<ValueEntry> {
        let mut key_buf = Vec::new();
        let mut val_buf = Vec::new();
        self.get_into_buf(key, &mut key_buf, &mut val_buf)
            .map(|live| {
                if live {
                    ValueEntry::Put(val_buf)
                } else {
                    ValueEntry::Tombstone
                }
            })
    }

    /// Look up `key` in a [`BlockKind::ColumnarPax`] block and decode ONLY the
    /// columns whose bit is set in `col_mask`, skipping all unprojected columns
    /// in O(1) via the column directory.
    ///
    /// Returns `Ok(None)` if `key` is absent or is a tombstone.
    pub fn get_projected(
        &self,
        key: &[u8],
        col_mask: u64,
        codec: &dyn RowCodec,
    ) -> Result<Option<(u16, Vec<Option<OwnedColumnValue>>)>, SstError> {
        if self.block_kind != BlockKind::ColumnarPax {
            return Err(SstError::InvalidEncoding(
                "get_projected called on RawKv block",
            ));
        }
        let pax = self
            .pax_meta
            .as_ref()
            .ok_or(SstError::InvalidEncoding("missing PAX metadata"))?;
        let mut key_buf = Vec::new();
        let Some(row_idx) = self.find_row_index(key, &mut key_buf) else {
            return Ok(None);
        };
        let Some(live_idx) = self.live_index_for_row(row_idx) else {
            return Ok(None);
        };
        let (table_id, table_row_idx) = pax
            .locate_live_row(live_idx)
            .ok_or(SstError::InvalidEncoding("live row index out of PAX range"))?;
        let table = pax
            .find_table(table_id)
            .ok_or(SstError::InvalidEncoding("PAX table metadata missing"))?;
        let schema = self.resolve_schema(table_id, codec)?;
        if schema.columns.len() != table.col_ranges.len() {
            return Err(SstError::InvalidEncoding(
                "PAX column count mismatches TableSchema",
            ));
        }

        let num_cols = table.col_ranges.len();
        let mut out = Vec::with_capacity(num_cols);
        for (c, &(col_start, col_end)) in table.col_ranges.iter().enumerate() {
            let selected = c < 64 && (col_mask & (1u64 << c)) != 0;
            if selected {
                let col_slice = &self.value_section[col_start..col_end];
                let val = decode_column_value(
                    col_slice,
                    schema.columns[c],
                    table.row_count as usize,
                    table_row_idx,
                )?;
                out.push(val);
            } else {
                out.push(None);
            }
        }
        Ok(Some((table_id, out)))
    }

    /// Return the first entry matching `bound` and `[clamp_low, clamp_high)`,
    /// writing key/value into reusable caller buffers.
    ///
    /// Returns:
    /// - `Some(true)`: live entry written to `key_out` and `val_out`.
    /// - `Some(false)`: tombstone written to `key_out`.
    /// - `None`: no matching entry in this block.
    pub fn first_entry_ge_into_buf(
        &self,
        bound: Bound<&[u8]>,
        clamp_low: Option<&[u8]>,
        clamp_high: Option<&[u8]>,
        key_out: &mut Vec<u8>,
        val_out: &mut Vec<u8>,
    ) -> Option<bool> {
        if self.num_rows == 0 || self.restarts.is_empty() {
            return None;
        }
        let seek_key: Option<&[u8]> = match (bound, clamp_low) {
            (Bound::Included(bk) | Bound::Excluded(bk), Some(lo)) => {
                Some(if lo > bk { lo } else { bk })
            }
            (Bound::Included(bk) | Bound::Excluded(bk), None) => Some(bk),
            (Bound::Unbounded, Some(lo)) => Some(lo),
            (Bound::Unbounded, None) => None,
        };
        let r_idx = match seek_key {
            Some(sk) => self.find_restart_for_key(sk),
            None => 0,
        };
        let mut cursor = self.restarts[r_idx] as usize;
        let mut row_idx = r_idx * RESTART_INTERVAL;
        let end_cursor = self.key_data.len();
        key_out.clear();

        while cursor < end_cursor && row_idx < self.num_rows as usize {
            let (shared, unshared, next_cur) = decode_key_entry(&self.key_data, cursor).ok()?;
            if shared > key_out.len() {
                return None;
            }
            key_out.truncate(shared);
            key_out.extend_from_slice(unshared);
            let k = key_out.as_slice();
            if let Some(hi) = clamp_high {
                if k >= hi {
                    return None;
                }
            }
            let ok_clamp = clamp_low.is_none_or(|lo| k >= lo);
            let ok_bound = match bound {
                Bound::Unbounded => true,
                Bound::Included(bk) => k >= bk,
                Bound::Excluded(bk) => k > bk,
            };
            if ok_clamp && ok_bound {
                return Some(self.write_row_into_buf(row_idx, val_out));
            }
            cursor = next_cur;
            row_idx += 1;
        }
        None
    }

    /// Return the first entry matching `bound` and `[clamp_low, clamp_high)`.
    pub fn first_entry_ge(
        &self,
        bound: Bound<&[u8]>,
        clamp_low: Option<&[u8]>,
        clamp_high: Option<&[u8]>,
        key_out: &mut Vec<u8>,
    ) -> Option<ValueEntry> {
        let mut val_out = Vec::new();
        self.first_entry_ge_into_buf(bound, clamp_low, clamp_high, key_out, &mut val_out)
            .map(|live| {
                if live {
                    ValueEntry::Put(val_out)
                } else {
                    ValueEntry::Tombstone
                }
            })
    }

    /// Return the last entry matching `bound` and `[clamp_low, clamp_high)`,
    /// reusing caller-supplied `scan_key`, `key_out`, and `val_out` buffers.
    ///
    /// Returns:
    /// - `Some(true)`: live entry written to `key_out` and `val_out`.
    /// - `Some(false)`: tombstone written to `key_out`.
    /// - `None`: no matching entry in this block.
    pub fn last_entry_le_into_buf(
        &self,
        bound: Bound<&[u8]>,
        clamp_low: Option<&[u8]>,
        clamp_high: Option<&[u8]>,
        scan_key: &mut Vec<u8>,
        key_out: &mut Vec<u8>,
        val_out: &mut Vec<u8>,
    ) -> Option<bool> {
        if self.num_rows == 0 || self.restarts.is_empty() {
            return None;
        }
        let bound_key: Option<&[u8]> = match bound {
            Bound::Unbounded => None,
            Bound::Included(bk) | Bound::Excluded(bk) => Some(bk),
        };
        let upper_hint: Option<&[u8]> = match (bound_key, clamp_high) {
            (Some(bk), Some(hi)) => Some(if hi < bk { hi } else { bk }),
            (Some(bk), None) => Some(bk),
            (None, Some(hi)) => Some(hi),
            (None, None) => None,
        };
        let start_r = match upper_hint {
            Some(uh) => self.find_restart_for_key(uh),
            None => self.restarts.len() - 1,
        };

        let mut r = start_r;
        loop {
            let seg_start = self.restarts[r] as usize;
            let seg_end = if r + 1 < self.restarts.len() {
                self.restarts[r + 1] as usize
            } else {
                self.key_data.len()
            };
            let mut cursor = seg_start;
            let mut row_idx = r * RESTART_INTERVAL;
            scan_key.clear();
            let mut best_row: Option<usize> = None;

            while cursor < seg_end && row_idx < self.num_rows as usize {
                let (shared, unshared, next_cur) =
                    decode_key_entry(&self.key_data, cursor).ok()?;
                if shared > scan_key.len() {
                    return None;
                }
                scan_key.truncate(shared);
                scan_key.extend_from_slice(unshared);
                let k = scan_key.as_slice();
                if let Some(hi) = clamp_high {
                    if k >= hi {
                        break;
                    }
                }
                let ok_bound = match bound {
                    Bound::Unbounded => true,
                    Bound::Included(bk) => k <= bk,
                    Bound::Excluded(bk) => k < bk,
                };
                if !ok_bound {
                    break;
                }
                if clamp_low.is_none_or(|lo| k >= lo) {
                    key_out.clear();
                    key_out.extend_from_slice(k);
                    best_row = Some(row_idx);
                }
                cursor = next_cur;
                row_idx += 1;
            }

            if let Some(br) = best_row {
                return Some(self.write_row_into_buf(br, val_out));
            }

            if r == 0 {
                return None;
            }
            if let Some(lo) = clamp_low {
                if let Some(rk) = self.key_at_restart(r) {
                    if rk < lo {
                        return None;
                    }
                }
            }
            r -= 1;
        }
    }

    /// Return the last entry matching `bound` and `[clamp_low, clamp_high)`.
    pub fn last_entry_le(
        &self,
        bound: Bound<&[u8]>,
        clamp_low: Option<&[u8]>,
        clamp_high: Option<&[u8]>,
        key_out: &mut Vec<u8>,
    ) -> Option<ValueEntry> {
        let mut scan_key = Vec::new();
        self.last_entry_le_into(bound, clamp_low, clamp_high, &mut scan_key, key_out)
    }

    /// Return the last entry matching `bound` and `[clamp_low, clamp_high)`,
    /// reusing caller-supplied `scan_key` and `key_out` scratch buffers.
    pub fn last_entry_le_into(
        &self,
        bound: Bound<&[u8]>,
        clamp_low: Option<&[u8]>,
        clamp_high: Option<&[u8]>,
        scan_key: &mut Vec<u8>,
        key_out: &mut Vec<u8>,
    ) -> Option<ValueEntry> {
        let mut val_out = Vec::new();
        self.last_entry_le_into_buf(
            bound,
            clamp_low,
            clamp_high,
            scan_key,
            key_out,
            &mut val_out,
        )
        .map(|live| {
            if live {
                ValueEntry::Put(val_out)
            } else {
                ValueEntry::Tombstone
            }
        })
    }

    /// Encode sorted entries as an MZST v3 `RawKv` block with no compression.
    pub fn encode_into(entries: &[(Vec<u8>, ValueEntry)], out: &mut Vec<u8>) {
        Self::encode_into_compressed(entries, CompressionCodec::None, out);
    }

    /// Encode sorted entries as an MZST v3 `RawKv` block with `codec`.
    pub fn encode_into_compressed(
        entries: &[(Vec<u8>, ValueEntry)],
        codec: CompressionCodec,
        out: &mut Vec<u8>,
    ) {
        let _ = Self::try_encode_into_compressed(entries, codec, out);
    }

    /// Encode sorted entries as an MZST v3 `RawKv` block with `codec`.
    pub fn try_encode_into_compressed(
        entries: &[(Vec<u8>, ValueEntry)],
        codec: CompressionCodec,
        out: &mut Vec<u8>,
    ) -> Result<(), SstError> {
        let num_rows = u16::try_from(entries.len())
            .map_err(|_| SstError::InvalidEncoding("block row count exceeds u16::MAX"))?;

        let mut key_sec = Vec::new();
        let mut restarts = Vec::with_capacity(entries.len().div_ceil(RESTART_INTERVAL).max(1));
        let mut prev_key: &[u8] = &[];
        let mut is_live = Vec::with_capacity(entries.len());
        let mut live_vals: Vec<Option<ColumnValue<'_>>> = Vec::with_capacity(entries.len());

        for (i, (key, value)) in entries.iter().enumerate() {
            let shared = if i % RESTART_INTERVAL == 0 {
                let off = u32::try_from(key_sec.len())
                    .map_err(|_| SstError::InvalidEncoding("key section exceeds 4 GiB"))?;
                restarts.push(off);
                0
            } else {
                common_prefix_len(prev_key, key)
            };
            let unshared = &key[shared..];
            put_varint(shared as u64, &mut key_sec);
            put_varint(unshared.len() as u64, &mut key_sec);
            key_sec.extend_from_slice(unshared);
            prev_key = key.as_slice();

            match value {
                ValueEntry::Put(val) => {
                    is_live.push(true);
                    live_vals.push(Some(ColumnValue::Blob(val.as_slice())));
                }
                ValueEntry::Tombstone => {
                    is_live.push(false);
                }
            }
        }

        if num_rows > 0 {
            for off in &restarts {
                key_sec.extend_from_slice(&off.to_le_bytes());
            }
            let num_restarts = u32::try_from(restarts.len())
                .map_err(|_| SstError::InvalidEncoding("restart count exceeds u32"))?;
            key_sec.extend_from_slice(&num_restarts.to_le_bytes());
        }

        let key_section_len = u32::try_from(key_sec.len())
            .map_err(|_| SstError::InvalidEncoding("key section exceeds 4 GiB"))?;

        let mut raw = Vec::with_capacity(7 + key_sec.len() + 16);
        raw.extend_from_slice(&num_rows.to_le_bytes());
        raw.push(BlockKind::RawKv as u8);
        raw.extend_from_slice(&key_section_len.to_le_bytes());
        raw.extend_from_slice(&key_sec);
        encode_tombstone_header(&is_live, &mut raw);
        if !live_vals.is_empty() {
            encode_column(ColumnType::Blob, &live_vals, &mut raw)?;
        }

        encode_framed_block(&raw, codec, out)
    }

    /// Decode a framed (CRC32 + codec header) MZST v3 data block without a [`RowCodec`].
    ///
    /// `RawKv` blocks are fully decoded into flat buffers for `get` / `iter`. `ColumnarPax`
    /// blocks parse their key section, tombstone header, and PAX column directories so
    /// [`Self::block_kind`] and [`Self::get_projected`] work immediately without
    /// materializing rows.
    pub fn decode(bytes: &[u8]) -> Result<Self, SstError> {
        Self::decode_inner(bytes, None, &[])
    }

    /// Decode a framed MZST v3 data block, storing `codec` for lazy on-demand
    /// [`BlockKind::ColumnarPax`] row decoding.
    pub fn decode_with_codec(bytes: &[u8], codec: Arc<dyn RowCodec>) -> Result<Self, SstError> {
        Self::decode_inner(bytes, Some(codec), &[])
    }

    /// Decode a framed MZST v3 data block with optional `codec` and SST-embedded
    /// `schemas` from [`SstIndex::schemas`] for schema-on-read.
    pub fn decode_with_codec_and_schemas(
        bytes: &[u8],
        codec: Option<Arc<dyn RowCodec>>,
        schemas: &[TableSchema],
    ) -> Result<Self, SstError> {
        Self::decode_inner(bytes, codec, schemas)
    }

    fn decode_inner(
        bytes: &[u8],
        codec: Option<Arc<dyn RowCodec>>,
        schemas: &[TableSchema],
    ) -> Result<Self, SstError> {
        let raw = decode_framed_block(bytes)?;
        if raw.len() < 7 {
            return Err(SstError::Truncated);
        }
        let num_rows = u16::from_le_bytes([raw[0], raw[1]]);
        let block_kind = BlockKind::from_tag(raw[2])?;
        let key_section_len = u32::from_le_bytes([raw[3], raw[4], raw[5], raw[6]]) as usize;
        let key_sec_end = 7usize
            .checked_add(key_section_len)
            .ok_or(SstError::InvalidEncoding("key section length overflow"))?;
        if key_sec_end > raw.len() {
            return Err(SstError::Truncated);
        }

        let key_sec = &raw[7..key_sec_end];
        let (key_data_slice, restarts_vec) = parse_key_section(key_sec, num_rows)?;

        let value_sec_slice = &raw[key_sec_end..];
        let mut vcur = 0usize;
        let tomb_tag = *value_sec_slice.get(vcur).ok_or(SstError::Truncated)?;
        vcur += 1;
        let tomb_mode = NullMode::from_tag(tomb_tag)?;
        let (live_count, tomb_bitmap): (usize, Arc<[u8]>) = match tomb_mode {
            NullMode::AllPresent => (num_rows as usize, Arc::from(&[][..])),
            NullMode::AllNull => (0usize, Arc::from(&[][..])),
            NullMode::Bitmap => {
                let bmap = read_and_validate_bitmap(value_sec_slice, &mut vcur, num_rows as usize)?;
                (count_present(bmap), Arc::from(bmap))
            }
        };

        let mut value_section: Arc<[u8]> = Arc::from(&[][..]);
        let mut decoded_values: Option<Arc<[u8]>> = None;
        let mut decoded_offsets: Option<Arc<[u32]>> = None;
        let mut pax_meta: Option<Arc<PaxBlockMeta>> = None;
        let mut pax_schemas: Arc<[TableSchema]> = Arc::from(&[][..]);
        let mut pax_codec: Option<Arc<dyn RowCodec>> = None;

        if live_count == 0 {
            if vcur != value_sec_slice.len() {
                return Err(SstError::InvalidEncoding(
                    "unexpected trailing bytes in all-tombstone block",
                ));
            }
            decoded_values = Some(Arc::from(&[][..]));
            decoded_offsets = Some(Arc::from([0u32].as_slice()));
        } else {
            match block_kind {
                BlockKind::RawKv => {
                    let (vals, offs) =
                        decode_blob_column_flat(&value_sec_slice[vcur..], live_count)?;
                    decoded_values = Some(Arc::from(vals));
                    decoded_offsets = Some(Arc::from(offs));
                }
                BlockKind::ColumnarPax => {
                    let meta = PaxBlockMeta::parse(value_sec_slice, vcur, live_count)?;
                    value_section = Arc::from(value_sec_slice);
                    pax_meta = Some(Arc::new(meta));
                    if !schemas.is_empty() {
                        let mut sorted = schemas.to_vec();
                        sorted.sort_by_key(|s| s.table_id);
                        pax_schemas = Arc::from(sorted);
                    }
                    pax_codec = codec;
                }
            }
        }

        Ok(Self {
            key_data: Arc::from(key_data_slice),
            restarts: Arc::from(restarts_vec),
            value_section,
            block_kind,
            num_rows,
            tomb_mode,
            tomb_bitmap,
            decoded_values,
            decoded_offsets,
            pax_meta,
            pax_schemas,
            pax_codec,
        })
    }
}

/// Append the 3-mode tombstone header (`AllPresent` = all live, `AllNull` = all tombstone,
/// `Bitmap` = bit `i = 1` live).
pub(crate) fn encode_tombstone_header(is_live: &[bool], out: &mut Vec<u8>) {
    if is_live.is_empty() {
        out.push(NullMode::AllNull as u8);
        return;
    }
    let live_count = is_live.iter().filter(|&&b| b).count();
    if live_count == 0 {
        out.push(NullMode::AllNull as u8);
    } else if live_count == is_live.len() {
        out.push(NullMode::AllPresent as u8);
    } else {
        out.push(NullMode::Bitmap as u8);
        let bitmap_len = null_bitmap_len(is_live.len());
        let start = out.len();
        out.resize(start + bitmap_len, 0u8);
        for (i, &live) in is_live.iter().enumerate() {
            if live {
                out[start + (i >> 3)] |= 1u8 << (i & 7);
            }
        }
    }
}

fn parse_key_section(key_sec: &[u8], num_rows: u16) -> Result<(&[u8], Vec<u32>), SstError> {
    if num_rows == 0 {
        if !key_sec.is_empty() {
            return Err(SstError::InvalidEncoding("empty block has trailing key data"));
        }
        return Ok((&[], Vec::new()));
    }
    if key_sec.len() < 4 {
        return Err(SstError::Truncated);
    }
    let n = key_sec.len();
    let restart_count =
        u32::from_le_bytes([key_sec[n - 4], key_sec[n - 3], key_sec[n - 2], key_sec[n - 1]])
            as usize;
    if restart_count == 0 {
        return Err(SstError::InvalidEncoding(
            "non-empty block missing restart points",
        ));
    }
    let restarts_bytes = restart_count
        .checked_mul(4)
        .ok_or(SstError::InvalidEncoding("restart count overflow"))?;
    let trailer_bytes = restarts_bytes
        .checked_add(4)
        .ok_or(SstError::InvalidEncoding("restart trailer overflow"))?;
    if trailer_bytes > n {
        return Err(SstError::Truncated);
    }
    let data_end = n - trailer_bytes;
    let key_data = &key_sec[..data_end];
    let mut restarts = Vec::with_capacity(restart_count);
    let mut prev_off: Option<u32> = None;
    for i in 0..restart_count {
        let p = data_end + i * 4;
        let off = u32::from_le_bytes([key_sec[p], key_sec[p + 1], key_sec[p + 2], key_sec[p + 3]]);
        if (off as usize) >= data_end {
            return Err(SstError::InvalidEncoding("restart offset out of bounds"));
        }
        if i == 0 && off != 0 {
            return Err(SstError::InvalidEncoding("first restart offset must be 0"));
        }
        if let Some(prev) = prev_off {
            if off <= prev {
                return Err(SstError::InvalidEncoding(
                    "restart offsets not strictly ascending",
                ));
            }
        }
        let mut cursor = off as usize;
        let shared = get_varint_usize(key_data, &mut cursor)?;
        if shared != 0 {
            return Err(SstError::InvalidEncoding(
                "restart entry shared prefix must be 0",
            ));
        }
        prev_off = Some(off);
        restarts.push(off);
    }
    Ok((key_data, restarts))
}

fn materialize_pax_rows(
    value_section: &[u8],
    meta: &PaxBlockMeta,
    live_count: usize,
    pax_schemas: &[TableSchema],
    codec: &dyn RowCodec,
) -> Result<(Vec<u8>, Vec<u32>), SstError> {
    // Resolve schemas preferring SST-embedded `pax_schemas` over live `codec.schema`.
    let mut resolved_schemas: BTreeMap<u16, &TableSchema> = BTreeMap::new();
    let mut decoded_tables: BTreeMap<u16, Vec<Vec<Option<OwnedColumnValue>>>> = BTreeMap::new();
    for table in &meta.tables {
        let schema = if !pax_schemas.is_empty() {
            let idx = pax_schemas
                .binary_search_by_key(&table.table_id, |s| s.table_id)
                .map_err(|_| SstError::InvalidEncoding("schema missing for PAX table_id"))?;
            &pax_schemas[idx]
        } else {
            codec
                .schema(table.table_id)
                .ok_or(SstError::InvalidEncoding("schema missing for PAX table_id"))?
        };
        if schema.columns.len() != table.col_ranges.len() {
            return Err(SstError::InvalidEncoding(
                "PAX column count mismatches TableSchema",
            ));
        }
        let mut cols = Vec::with_capacity(table.col_ranges.len());
        for (c, &(col_start, col_end)) in table.col_ranges.iter().enumerate() {
            let col = decode_column(
                &value_section[col_start..col_end],
                schema.columns[c],
                table.row_count as usize,
            )?;
            cols.push(col);
        }
        resolved_schemas.insert(table.table_id, schema);
        decoded_tables.insert(table.table_id, cols);
    }

    let mut vals = Vec::new();
    let mut offs = Vec::with_capacity(live_count + 1);
    offs.push(0u32);
    let mut row_cursors: BTreeMap<u16, usize> = BTreeMap::new();
    let mut row_cols: Vec<Option<ColumnValue<'_>>> = Vec::new();

    for &(tid, run_len) in &meta.runs {
        let cols = decoded_tables
            .get(&tid)
            .ok_or(SstError::InvalidEncoding("PAX table missing"))?;
        let schema = resolved_schemas
            .get(&tid)
            .ok_or(SstError::InvalidEncoding("schema missing for PAX table_id"))?;
        let cur = row_cursors.entry(tid).or_insert(0);
        for _ in 0..run_len {
            let r = *cur;
            *cur += 1;
            row_cols.clear();
            for col in cols {
                let v = col
                    .get(r)
                    .ok_or(SstError::InvalidEncoding("PAX column row index out of range"))?;
                row_cols.push(v.as_ref().map(|ov| ov.as_borrowed()));
            }
            codec.encode_row_with_schema(schema, &row_cols, &mut vals)?;
            let off = u32::try_from(vals.len())
                .map_err(|_| SstError::InvalidEncoding("materialized PAX block exceeds 4 GiB"))?;
            offs.push(off);
        }
    }

    Ok((vals, offs))
}

/// Compute the exclusive upper bound key for a given byte prefix, if one exists.
pub fn next_prefix(prefix: &[u8]) -> Option<Vec<u8>> {
    for i in (0..prefix.len()).rev() {
        if prefix[i] < u8::MAX {
            let mut out = prefix[..=i].to_vec();
            out[i] += 1;
            return Some(out);
        }
    }
    None
}
