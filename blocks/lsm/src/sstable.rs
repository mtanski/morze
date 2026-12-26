//! Immutable MZST v2 SSTable builder and sans-IO decoder.
//!
//! Format v2 features:
//! - Prefix-delta key encoding with unsigned LEB128 varints and restart points
//!   every [`RESTART_INTERVAL`] entries.
//! - Per-block compression (`None`, `Lz4`, or optional `Zstd`) with automatic
//!   fallback to `None` when compression does not shrink the block.
//! - Flat zero-copy [`SstBlock`] backed by `Arc<[u8]>` + `Arc<[u32]>` restart
//!   offsets (no per-entry heap allocations).
//! - Shortest-separator keys in [`SstIndex`].

use std::cmp::Ordering;
use std::fmt;
use std::ops::Bound;
use std::sync::Arc;

use crc32fast::Hasher as Crc32Hasher;

use crate::bloom::{BloomError, BloomFilter, DEFAULT_BITS_PER_KEY};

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
    /// Optional Zstd block compression via `zstd` (requires the `zstd` feature).
    ///
    /// When the `zstd` feature is disabled, encoding falls back cleanly to
    /// [`CompressionCodec::Lz4`] (or [`CompressionCodec::None`] when LZ4 does
    /// not shrink the block) and decoding tag `2` returns
    /// [`SstError::InvalidEncoding`].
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
fn encode_framed_block(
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
            #[cfg(feature = "zstd")]
            {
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
            #[cfg(not(feature = "zstd"))]
            {
                encode_lz4_or_raw(raw, uncomp_len, out);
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
fn decode_framed_block(bytes: &[u8]) -> Result<Vec<u8>, SstError> {
    let payload = verify_crc_trailer(bytes)?;
    if payload.len() < 5 {
        return Err(SstError::Truncated);
    }
    let codec = CompressionCodec::from_tag(payload[0])?;
    let uncomp_len = u32::from_le_bytes([payload[1], payload[2], payload[3], payload[4]]) as usize;
    if uncomp_len > MAX_DECOMPRESSED_BLOCK_BYTES {
        return Err(SstError::InvalidEncoding("uncompressed block size exceeds limit"));
    }
    let body = &payload[5..];
    match codec {
        CompressionCodec::None => {
            if body.len() != uncomp_len {
                return Err(SstError::InvalidEncoding("uncompressed block length mismatch"));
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
            #[cfg(feature = "zstd")]
            {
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
            #[cfg(not(feature = "zstd"))]
            {
                let _ = body;
                Err(SstError::InvalidEncoding("zstd feature not enabled"))
            }
        }
    }
}

#[inline]
fn put_varint(mut val: u64, out: &mut Vec<u8>) {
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
fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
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

/// Raw decoded entry slice triple `(shared_len, unshared_key, value_opt)` with next offset.
#[inline]
fn decode_raw_entry(data: &[u8], mut cursor: usize) -> Result<(usize, &[u8], Option<&[u8]>, usize), SstError> {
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
        self.data.len() + self.restarts.len() * std::mem::size_of::<u32>() + std::mem::size_of::<Self>()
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
        let (shared, unshared, val_opt, next_cur) =
            decode_raw_entry(&self.data, cursor).ok()?;
        if shared > key_buf.len() {
            return None;
        }
        key_buf.truncate(shared);
        key_buf.extend_from_slice(unshared);
        Some((next_cur, val_opt))
    }

    /// Materialize all entries into a `Vec` (intended for tests and diagnostics).
    pub fn to_entries(&self) -> Vec<(Vec<u8>, ValueEntry)> {
        self.iter().collect()
    }

    /// Read the full key stored at restart point `restart_idx` (zero-copy slice).
    #[inline]
    fn key_at_restart(&self, restart_idx: usize) -> Option<&[u8]> {
        let off = *self.restarts.get(restart_idx)? as usize;
        let (shared, unshared, _, _) = decode_raw_entry(&self.data, off).ok()?;
        if shared != 0 {
            return None;
        }
        Some(unshared)
    }

    /// Return the largest restart index whose key is `<= key` (or `0` if none).
    fn find_restart_for_key(&self, key: &[u8]) -> usize {
        let n = self.restarts.len();
        if n <= 1 {
            return 0;
        }
        let mut left = 0usize;
        let mut right = n - 1;
        while left < right {
            let mid = (left + right + 1) / 2;
            match self.key_at_restart(mid) {
                Some(rk) if rk <= key => left = mid,
                _ => right = mid - 1,
            }
        }
        left
    }

    /// Zero-copy borrowed lookup for `key`, reusing `key_buf` for prefix reconstruction.
    ///
    /// Returns:
    /// - `None` if the key is absent.
    /// - `Some(None)` if the key is a tombstone.
    /// - `Some(Some(val_slice))` if the key is a live value.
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
    /// Writes the winning key into `key_out` (reusing its allocation).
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
    /// Writes the winning key into `key_out` (reusing its allocation).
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

    /// Encode sorted entries using prefix-delta + restart points and `codec`,
    /// returning an error if the uncompressed block exceeds `u32::MAX` bytes.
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
        let restart_count = u32::from_le_bytes([raw[n - 8], raw[n - 7], raw[n - 6], raw[n - 5]]) as usize;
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
                    return Err(SstError::InvalidEncoding("restart offsets not strictly ascending"));
                }
            }
            let mut cursor = off as usize;
            let shared = get_varint(&raw[..data_end], &mut cursor)?;
            if shared != 0 {
                return Err(SstError::InvalidEncoding("restart entry shared prefix must be 0"));
            }
            prev_off = Some(off);
            restarts.push(off);
        }

        if num_entries > 0 && restarts.is_empty() {
            return Err(SstError::InvalidEncoding("non-empty block missing restart points"));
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
        keys_bytes + self.entries.len() * std::mem::size_of::<IndexEntry>() + std::mem::size_of::<Self>()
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

    /// Encode the index block with `codec` and a CRC32 trailer, returning an
    /// error if the uncompressed index exceeds `u32::MAX` bytes.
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
pub struct SstBuilder {
    block_size: usize,
    bits_per_key: usize,
    codec: CompressionCodec,
    buf: Vec<u8>,
    current_block: Vec<(Vec<u8>, ValueEntry)>,
    current_block_bytes: usize,
    index_entries: Vec<IndexEntry>,
    pending_index_entry: Option<(Vec<u8>, u64, u32)>,
    key_hashes: Vec<(u64, u64)>,
    min_key: Option<Vec<u8>>,
    last_key: Option<Vec<u8>>,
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
            current_block: Vec::new(),
            current_block_bytes: 0,
            index_entries: Vec::new(),
            pending_index_entry: None,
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

    /// Actual compressed bytes emitted so far plus the unflushed block estimate.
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
        let entry_size = 3 + key.len() + val_bytes;

        if !self.current_block.is_empty() && self.current_block_bytes + entry_size > self.block_size
        {
            self.flush_current_block()?;
        }

        // If the previous block just flushed, finalize its shortest separator using this new key.
        if let Some((prev_last, offset, len)) = self.pending_index_entry.take() {
            let sep = find_shortest_separator(&prev_last, &key);
            self.index_entries.push(IndexEntry {
                last_key: sep,
                offset,
                len,
            });
        }

        self.last_key = Some(key.clone());
        self.key_hashes.push(BloomFilter::key_hash(&key));
        self.current_block.push((key, value));
        self.current_block_bytes += entry_size;
        self.num_entries += 1;
        Ok(())
    }

    fn flush_current_block(&mut self) -> Result<(), SstError> {
        if self.current_block.is_empty() {
            return Ok(());
        }
        let offset = self.buf.len() as u64;
        let last_key = self
            .current_block
            .last()
            .expect("current_block checked non-empty")
            .0
            .clone();
        SstBlock::try_encode_into_compressed(&self.current_block, self.codec, &mut self.buf)?;
        let len = u32::try_from(self.buf.len() as u64 - offset)
            .map_err(|_| SstError::InvalidEncoding("encoded block exceeds 4 GiB"))?;
        self.pending_index_entry = Some((last_key, offset, len));
        self.current_block.clear();
        self.current_block_bytes = 0;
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
