//! Immutable MZST v2 SSTable builder and sans-IO decoder.
//!
//! Format v2 features:
//! - Prefix-delta key encoding with unsigned LEB128 varints and restart points
//!   every [`RESTART_INTERVAL`] entries.
//! - Per-block compression (`None`, `Lz4`, or `Zstd`) with automatic
//!   fallback to `None` when compression does not shrink the block.
//! - Flat zero-copy [`SstBlock`] backed by `Arc<[u8]>` + `Arc<[u32]>` restart
//!   offsets (no per-entry heap allocations).
//! - Shortest-separator keys in [`SstIndex`].

#[path = "sstable_builder.rs"]
mod builder;

pub use builder::{IndexEntry, SstBuildResult, SstBuilder, SstFooter, SstIndex};

use std::cmp::Ordering;
use std::fmt;
use std::ops::Bound;
use std::sync::Arc;

use crc32fast::Hasher as Crc32Hasher;

use crate::bloom::BloomError;

/// Magic bytes identifying an MZST SSTable footer.
pub const SST_MAGIC: [u8; 4] = *b"MZST";

/// Current on-disk SSTable format version.
pub const SST_VERSION: u16 = 2;

/// Fixed footer size in bytes.
pub const SST_FOOTER_SIZE: usize = 64;

/// Default target uncompressed data block size (16 KiB).
pub const DEFAULT_BLOCK_SIZE: usize = 16 * 1024;

/// Number of entries between prefix-delta restart points.
pub const RESTART_INTERVAL: usize = 16;

/// Upper bound on uncompressed block size accepted during decode (64 MiB).
pub const MAX_DECOMPRESSED_BLOCK_BYTES: usize = 64 * 1024 * 1024;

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
fn get_varint(data: &[u8], cursor: &mut usize) -> Result<usize, SstError> {
    let mut val = 0u64;
    let mut shift = 0u32;
    loop {
        if *cursor >= data.len() {
            return Err(SstError::Truncated);
        }
        let byte = data[*cursor];
        *cursor += 1;
        let low = (byte & 0x7f) as u64;
        if shift == 63 && low > 1 {
            return Err(SstError::InvalidEncoding("varint overflow"));
        }
        val |= low << shift;
        if (byte & 0x80) == 0 {
            return usize::try_from(val)
                .map_err(|_| SstError::InvalidEncoding("varint exceeds usize"));
        }
        shift += 7;
        if shift >= 70 {
            return Err(SstError::InvalidEncoding("varint too long"));
        }
    }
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

type RawEntry<'a> = (usize, &'a [u8], Option<&'a [u8]>, usize);

/// Raw decoded entry slice triple `(shared_len, unshared_key, value_opt)` with next offset.
#[inline]
fn decode_raw_entry(data: &[u8], mut cursor: usize) -> Result<RawEntry<'_>, SstError> {
    let shared_len = get_varint(data, &mut cursor)?;
    let unshared_len = get_varint(data, &mut cursor)?;
    let val_len_plus_1 = get_varint(data, &mut cursor)?;
    let key_end = cursor
        .checked_add(unshared_len)
        .ok_or(SstError::InvalidEncoding("key length overflow"))?;
    if key_end > data.len() {
        return Err(SstError::Truncated);
    }
    let unshared_key = &data[cursor..key_end];
    cursor = key_end;
    let val_opt = if val_len_plus_1 == 0 {
        None
    } else {
        let val_len = val_len_plus_1 - 1;
        let val_end = cursor
            .checked_add(val_len)
            .ok_or(SstError::InvalidEncoding("value length overflow"))?;
        if val_end > data.len() {
            return Err(SstError::Truncated);
        }
        let slice = &data[cursor..val_end];
        cursor = val_end;
        Some(slice)
    };
    Ok((shared_len, unshared_key, val_opt, cursor))
}

/// Flat zero-copy decoded SSTable data block backed by a single contiguous byte buffer.
///
/// Entries are prefix-delta encoded with unsigned LEB128 varints and restart
/// points every [`RESTART_INTERVAL`] entries, avoiding per-entry heap allocations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SstBlock {
    data: Arc<[u8]>,
    restarts: Arc<[u32]>,
    num_entries: u32,
}

/// Forward iterator over a flat [`SstBlock`].
pub struct SstBlockIter<'a> {
    block: &'a SstBlock,
    cursor: usize,
    idx: u32,
    key_buf: Vec<u8>,
}

impl<'a> SstBlockIter<'a> {
    /// Advance and return a borrowed view `(&key_buf, Option<&val>)` reusing `key_buf`.
    pub fn next_borrowed(&mut self) -> Option<(&[u8], Option<&[u8]>)> {
        if self.idx >= self.block.num_entries {
            return None;
        }
        let (shared, unshared, val_opt, next_cur) =
            decode_raw_entry(&self.block.data, self.cursor).ok()?;
        if shared > self.key_buf.len() {
            return None;
        }
        self.key_buf.truncate(shared);
        self.key_buf.extend_from_slice(unshared);
        self.cursor = next_cur;
        self.idx += 1;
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
    /// Number of entries in this block.
    #[inline]
    pub fn num_entries(&self) -> u32 {
        self.num_entries
    }

    /// Return `true` if the block contains zero entries.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.num_entries == 0
    }

    /// Estimated heap memory footprint in bytes (used for byte-weighted caching).
    #[inline]
    pub fn estimated_bytes(&self) -> usize {
        self.data.len()
            + self.restarts.len() * std::mem::size_of::<u32>()
            + std::mem::size_of::<Self>()
    }

    /// Raw contiguous entry bytes (for inspection/diagnostics).
    #[inline]
    pub fn raw_data(&self) -> &[u8] {
        &self.data
    }

    /// Restart offset table.
    #[inline]
    pub fn restart_offsets(&self) -> &[u32] {
        &self.restarts
    }

    /// Forward iterator over all entries in sorted order.
    #[inline]
    pub fn iter(&self) -> SstBlockIter<'_> {
        SstBlockIter {
            block: self,
            cursor: 0,
            idx: 0,
            key_buf: Vec::new(),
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
        if idx >= self.num_entries {
            return None;
        }
        let (shared, unshared, val_opt, next_cur) = decode_raw_entry(&self.data, cursor).ok()?;
        if shared > key_buf.len() {
            return None;
        }
        key_buf.truncate(shared);
        key_buf.extend_from_slice(unshared);
        Some((next_cur, val_opt))
    }

    /// Decode a single entry at `(cursor, idx)`, updating `key_buf` in place
    /// and returning `(next_cursor, value_byte_range)` into [`Self::raw_data`].
    pub(crate) fn decode_entry_offsets_at(
        &self,
        cursor: usize,
        idx: u32,
        key_buf: &mut Vec<u8>,
    ) -> Option<(usize, Option<(usize, usize)>)> {
        if idx >= self.num_entries {
            return None;
        }
        let (shared, unshared, val_opt, next_cur) = decode_raw_entry(&self.data, cursor).ok()?;
        if shared > key_buf.len() {
            return None;
        }
        key_buf.truncate(shared);
        key_buf.extend_from_slice(unshared);
        let val_range = val_opt.map(|v| (next_cur - v.len(), next_cur));
        Some((next_cur, val_range))
    }

    /// Materialize all entries into a `Vec` (intended for tests and diagnostics).
    pub fn to_entries(&self) -> Vec<(Vec<u8>, ValueEntry)> {
        self.iter().collect()
    }

    #[inline]
    fn key_at_restart(&self, restart_idx: usize) -> Option<&[u8]> {
        let off = *self.restarts.get(restart_idx)? as usize;
        let (shared, unshared, _, _) = decode_raw_entry(&self.data, off).ok()?;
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

    /// Zero-copy borrowed lookup for `key`, reusing `key_buf` for prefix reconstruction.
    pub fn get_into<'a>(&'a self, key: &[u8], key_buf: &mut Vec<u8>) -> Option<Option<&'a [u8]>> {
        if self.num_entries == 0 || self.restarts.is_empty() {
            return None;
        }
        let r_idx = self.find_restart_for_key(key);
        let mut cursor = self.restarts[r_idx] as usize;
        let end_cursor = self.data.len();
        key_buf.clear();

        while cursor < end_cursor {
            let (shared, unshared, val_opt, next_cur) =
                decode_raw_entry(&self.data, cursor).ok()?;
            if shared > key_buf.len() {
                return None;
            }
            key_buf.truncate(shared);
            key_buf.extend_from_slice(unshared);
            match key_buf.as_slice().cmp(key) {
                Ordering::Equal => return Some(val_opt),
                Ordering::Greater => return None,
                Ordering::Less => {}
            }
            cursor = next_cur;
        }
        None
    }

    /// Binary-search restart points and scan for `key` inside this block.
    pub fn get(&self, key: &[u8]) -> Option<ValueEntry> {
        let mut key_buf = Vec::new();
        self.get_into(key, &mut key_buf).map(|v_opt| match v_opt {
            Some(v) => ValueEntry::Put(v.to_vec()),
            None => ValueEntry::Tombstone,
        })
    }

    /// Return the first entry matching `bound` and `[clamp_low, clamp_high)`.
    pub fn first_entry_ge(
        &self,
        bound: Bound<&[u8]>,
        clamp_low: Option<&[u8]>,
        clamp_high: Option<&[u8]>,
        key_out: &mut Vec<u8>,
    ) -> Option<ValueEntry> {
        if self.num_entries == 0 || self.restarts.is_empty() {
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
        let end_cursor = self.data.len();
        key_out.clear();

        while cursor < end_cursor {
            let (shared, unshared, val_opt, next_cur) =
                decode_raw_entry(&self.data, cursor).ok()?;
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
                let entry = match val_opt {
                    Some(v) => ValueEntry::Put(v.to_vec()),
                    None => ValueEntry::Tombstone,
                };
                return Some(entry);
            }
            cursor = next_cur;
        }
        None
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
        if self.num_entries == 0 || self.restarts.is_empty() {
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
                self.data.len()
            };
            let mut cursor = seg_start;
            scan_key.clear();
            let mut best_val: Option<Option<&[u8]>> = None;

            while cursor < seg_end {
                let (shared, unshared, val_opt, next_cur) =
                    decode_raw_entry(&self.data, cursor).ok()?;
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
                    best_val = Some(val_opt);
                }
                cursor = next_cur;
            }

            if let Some(best_v) = best_val {
                let entry = match best_v {
                    Some(v) => ValueEntry::Put(v.to_vec()),
                    None => ValueEntry::Tombstone,
                };
                return Some(entry);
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

    /// Encode sorted entries using prefix-delta + restart points with no compression.
    pub fn encode_into(entries: &[(Vec<u8>, ValueEntry)], out: &mut Vec<u8>) {
        Self::encode_into_compressed(entries, CompressionCodec::None, out);
    }

    /// Encode sorted entries using prefix-delta + restart points and `codec`.
    pub fn encode_into_compressed(
        entries: &[(Vec<u8>, ValueEntry)],
        codec: CompressionCodec,
        out: &mut Vec<u8>,
    ) {
        Self::try_encode_into_compressed(entries, codec, out).expect("block exceeds 4 GiB");
    }

    /// Encode sorted entries using prefix-delta + restart points and `codec`.
    pub fn try_encode_into_compressed(
        entries: &[(Vec<u8>, ValueEntry)],
        codec: CompressionCodec,
        out: &mut Vec<u8>,
    ) -> Result<(), SstError> {
        let mut raw = Vec::new();
        let mut restarts = Vec::with_capacity(entries.len().div_ceil(RESTART_INTERVAL).max(1));
        let mut prev_key: &[u8] = &[];

        for (i, (key, value)) in entries.iter().enumerate() {
            let shared = if i % RESTART_INTERVAL == 0 {
                let off = u32::try_from(raw.len())
                    .map_err(|_| SstError::InvalidEncoding("block exceeds 4 GiB"))?;
                restarts.push(off);
                0
            } else {
                common_prefix_len(prev_key, key)
            };
            let unshared = &key[shared..];
            let val_len_plus_1: u64 = match value {
                ValueEntry::Tombstone => 0,
                ValueEntry::Put(val) => (val.len() as u64) + 1,
            };
            put_varint(shared as u64, &mut raw);
            put_varint(unshared.len() as u64, &mut raw);
            put_varint(val_len_plus_1, &mut raw);
            raw.extend_from_slice(unshared);
            if let ValueEntry::Put(val) = value {
                raw.extend_from_slice(val);
            }
            prev_key = key.as_slice();
        }

        for off in &restarts {
            raw.extend_from_slice(&off.to_le_bytes());
        }
        let num_restarts = u32::try_from(restarts.len())
            .map_err(|_| SstError::InvalidEncoding("restart count exceeds u32"))?;
        let num_entries = u32::try_from(entries.len())
            .map_err(|_| SstError::InvalidEncoding("entry count exceeds u32"))?;
        raw.extend_from_slice(&num_restarts.to_le_bytes());
        raw.extend_from_slice(&num_entries.to_le_bytes());

        encode_framed_block(&raw, codec, out)
    }

    /// Decode a framed (CRC32 + codec header) prefix-delta data block.
    pub fn decode(bytes: &[u8]) -> Result<Self, SstError> {
        let raw = decode_framed_block(bytes)?;
        if raw.len() < 8 {
            return Err(SstError::Truncated);
        }
        let n = raw.len();
        let restart_count =
            u32::from_le_bytes([raw[n - 8], raw[n - 7], raw[n - 6], raw[n - 5]]) as usize;
        let num_entries = u32::from_le_bytes([raw[n - 4], raw[n - 3], raw[n - 2], raw[n - 1]]);

        let restarts_bytes = restart_count
            .checked_mul(4)
            .ok_or(SstError::InvalidEncoding("restart count overflow"))?;
        let trailer_bytes = restarts_bytes
            .checked_add(8)
            .ok_or(SstError::InvalidEncoding("restart trailer overflow"))?;
        if trailer_bytes > n {
            return Err(SstError::Truncated);
        }

        let data_end = n - trailer_bytes;
        let mut restarts = Vec::with_capacity(restart_count);
        let mut prev_off: Option<u32> = None;
        for i in 0..restart_count {
            let p = data_end + i * 4;
            let off = u32::from_le_bytes([raw[p], raw[p + 1], raw[p + 2], raw[p + 3]]);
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
            let shared = get_varint(&raw[..data_end], &mut cursor)?;
            if shared != 0 {
                return Err(SstError::InvalidEncoding(
                    "restart entry shared prefix must be 0",
                ));
            }
            prev_off = Some(off);
            restarts.push(off);
        }

        if num_entries > 0 && restarts.is_empty() {
            return Err(SstError::InvalidEncoding(
                "non-empty block missing restart points",
            ));
        }
        if num_entries == 0 && data_end != 0 {
            return Err(SstError::InvalidEncoding("empty block has trailing data"));
        }

        let data: Arc<[u8]> = Arc::from(&raw[..data_end]);
        let restarts: Arc<[u32]> = Arc::from(restarts);
        Ok(Self {
            data,
            restarts,
            num_entries,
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
