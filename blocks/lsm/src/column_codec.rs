//! Typed columnar codecs for the Ressi PAX SSTable format.
//!
//! Each column slice is strictly typed ([`ColumnType`]) with no `Mixed` fallback:
//! - 3-mode dense-packed null header ([`NullMode`]): `AllPresent`, `AllNull`, or `Bitmap`.
//! - `Int64`: auto-selects smallest of `Rle`, `DeltaForBitpack` (wrapping ZigZag + FOR), or `Raw`.
//! - `Float64`: auto-selects smallest of `Rle` (bit-exact `f64::to_bits()`) or `Raw`.
//! - `Text` / `Blob`: auto-selects smallest of `Dict` (<= 255 distinct, bit-packed codes),
//!   `PrefixDelta` (front-coded shared prefix), or `Raw`. `Text` strictly validates UTF-8.

use std::collections::HashMap;

use crate::sstable::{common_prefix_len, put_varint, SstError};

/// Recommended maximum rows per PAX column block (32-byte null bitmap).
pub const MAX_BLOCK_ROWS: usize = 256;

/// Maximum distinct entries allowed in a column dictionary (`u8` tag).
pub const MAX_DICT_ENTRIES: usize = 255;

/// Maximum columns allowed when decoding a [`TableSchema`].
pub const MAX_SCHEMA_COLUMNS: usize = 4096;

/// Upper bound on byte length of a single decoded `Text`/`Blob` value.
const MAX_VALUE_BYTES: usize = 64 * 1024 * 1024;

/// Strict column value type tag stored in SST table schemas.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ColumnType {
    /// Signed 64-bit integer.
    Int64 = 0,
    /// IEEE 754 64-bit floating-point number (preserved bit-exactly).
    Float64 = 1,
    /// Valid UTF-8 string.
    Text = 2,
    /// Arbitrary byte sequence.
    Blob = 3,
}

impl ColumnType {
    /// Decode a column type tag byte.
    #[inline]
    pub fn from_tag(tag: u8) -> Result<Self, SstError> {
        match tag {
            0 => Ok(ColumnType::Int64),
            1 => Ok(ColumnType::Float64),
            2 => Ok(ColumnType::Text),
            3 => Ok(ColumnType::Blob),
            _ => Err(SstError::InvalidEncoding("unknown column type tag")),
        }
    }
}

/// Borrowed typed column value.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ColumnValue<'a> {
    /// Signed 64-bit integer.
    Int64(i64),
    /// IEEE 754 64-bit floating-point number.
    Float64(f64),
    /// Borrowed UTF-8 string slice.
    Text(&'a str),
    /// Borrowed byte slice.
    Blob(&'a [u8]),
}

impl<'a> ColumnValue<'a> {
    /// Return the [`ColumnType`] tag matching this value.
    #[inline]
    pub fn column_type(self) -> ColumnType {
        match self {
            ColumnValue::Int64(_) => ColumnType::Int64,
            ColumnValue::Float64(_) => ColumnType::Float64,
            ColumnValue::Text(_) => ColumnType::Text,
            ColumnValue::Blob(_) => ColumnType::Blob,
        }
    }

    /// Convert this borrowed value into an [`OwnedColumnValue`].
    #[inline]
    pub fn to_owned_value(self) -> OwnedColumnValue {
        match self {
            ColumnValue::Int64(v) => OwnedColumnValue::Int64(v),
            ColumnValue::Float64(v) => OwnedColumnValue::Float64(v),
            ColumnValue::Text(s) => OwnedColumnValue::Text(s.to_owned()),
            ColumnValue::Blob(b) => OwnedColumnValue::Blob(b.to_vec()),
        }
    }
}

/// Owned typed column value returned by column decoders.
#[derive(Debug, Clone, PartialEq)]
pub enum OwnedColumnValue {
    /// Signed 64-bit integer.
    Int64(i64),
    /// IEEE 754 64-bit floating-point number.
    Float64(f64),
    /// Owned UTF-8 string.
    Text(String),
    /// Owned byte buffer.
    Blob(Vec<u8>),
}

impl OwnedColumnValue {
    /// Return the [`ColumnType`] tag matching this value.
    #[inline]
    pub fn column_type(&self) -> ColumnType {
        match self {
            OwnedColumnValue::Int64(_) => ColumnType::Int64,
            OwnedColumnValue::Float64(_) => ColumnType::Float64,
            OwnedColumnValue::Text(_) => ColumnType::Text,
            OwnedColumnValue::Blob(_) => ColumnType::Blob,
        }
    }

    /// Borrow this owned value as a [`ColumnValue`].
    #[inline]
    pub fn as_borrowed(&self) -> ColumnValue<'_> {
        match self {
            OwnedColumnValue::Int64(v) => ColumnValue::Int64(*v),
            OwnedColumnValue::Float64(v) => ColumnValue::Float64(*v),
            OwnedColumnValue::Text(s) => ColumnValue::Text(s.as_str()),
            OwnedColumnValue::Blob(b) => ColumnValue::Blob(b.as_slice()),
        }
    }
}

/// Table schema descriptor stored in SST metadata blocks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableSchema {
    /// Stable table identifier.
    pub table_id: u16,
    /// Ordered column types matching PAX column indices.
    pub columns: Vec<ColumnType>,
}

impl TableSchema {
    /// Append the binary encoding of this schema to `out`.
    pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<(), SstError> {
        if self.columns.len() > MAX_SCHEMA_COLUMNS {
            return Err(SstError::InvalidEncoding("too many schema columns"));
        }
        let col_count = u16::try_from(self.columns.len())
            .map_err(|_| SstError::InvalidEncoding("schema column count overflows u16"))?;
        out.extend_from_slice(&self.table_id.to_le_bytes());
        out.extend_from_slice(&col_count.to_le_bytes());
        for col in &self.columns {
            out.push(*col as u8);
        }
        Ok(())
    }

    /// Decode a [`TableSchema`] from the start of `buf`, returning `(schema, bytes_consumed)`.
    pub fn decode(buf: &[u8]) -> Result<(Self, usize), SstError> {
        if buf.len() < 4 {
            return Err(SstError::Truncated);
        }
        let table_id = u16::from_le_bytes([buf[0], buf[1]]);
        let col_count = u16::from_le_bytes([buf[2], buf[3]]) as usize;
        if col_count > MAX_SCHEMA_COLUMNS {
            return Err(SstError::InvalidEncoding("schema column count exceeds limit"));
        }
        let end = 4usize
            .checked_add(col_count)
            .ok_or(SstError::InvalidEncoding("schema length overflow"))?;
        if buf.len() < end {
            return Err(SstError::Truncated);
        }
        let mut columns = Vec::new();
        columns
            .try_reserve(col_count)
            .map_err(|_| SstError::InvalidEncoding("schema allocation failed"))?;
        for &tag in &buf[4..end] {
            columns.push(ColumnType::from_tag(tag)?);
        }
        Ok((Self { table_id, columns }, end))
    }
}

/// SQL-agnostic row encoder/decoder enabling PAX columnar SSTable blocks.
pub trait RowCodec: Send + Sync {
    /// Return the stable table identifier for `key`, or `None` if this key is raw KV.
    fn table_id_for_key(&self, key: &[u8]) -> Option<u16>;

    /// Return the [`TableSchema`] for `table_id`, if registered.
    fn schema(&self, table_id: u16) -> Option<&TableSchema>;

    /// Decode a serialized row value into borrowed typed column values.
    fn decode_row<'a>(
        &self,
        table_id: u16,
        value: &'a [u8],
        out: &mut Vec<Option<ColumnValue<'a>>>,
    ) -> Result<(), SstError>;

    /// Re-encode typed column values into the row's canonical byte representation.
    fn encode_row(
        &self,
        table_id: u16,
        cols: &[Option<ColumnValue<'_>>],
        out: &mut Vec<u8>,
    ) -> Result<(), SstError>;

    /// Re-encode typed column values using an explicit [`TableSchema`] (used for
    /// schema-on-read when reading older SSTs after `ALTER TABLE ADD COLUMN`).
    fn encode_row_with_schema(
        &self,
        schema: &TableSchema,
        cols: &[Option<ColumnValue<'_>>],
        out: &mut Vec<u8>,
    ) -> Result<(), SstError> {
        self.encode_row(schema.table_id, cols, out)
    }
}

/// 3-mode dense-packed nullability header stored at the start of every column chunk.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NullMode {
    /// Every row is non-null (0 bitmap bytes).
    AllPresent = 0,
    /// Every row is NULL (0 bitmap bytes, 0 payload bytes).
    AllNull = 1,
    /// Explicit bitmap of `ceil(num_rows / 8)` bytes; bit `i = 1` means present.
    Bitmap = 2,
}

impl NullMode {
    /// Decode a null mode tag byte.
    #[inline]
    pub fn from_tag(tag: u8) -> Result<Self, SstError> {
        match tag {
            0 => Ok(NullMode::AllPresent),
            1 => Ok(NullMode::AllNull),
            2 => Ok(NullMode::Bitmap),
            _ => Err(SstError::InvalidEncoding("unknown null mode tag")),
        }
    }
}

/// Encoding tag for dense-packed `Int64` columns.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntEncoding {
    /// Uncompressed little-endian `i64` values.
    Raw = 0,
    /// Run-length encoded `(i64, run_len)` pairs.
    Rle = 1,
    /// Wrapping delta + ZigZag + Frame-of-Reference bit-packed stream.
    DeltaForBitpack = 2,
}

impl IntEncoding {
    /// Decode an integer column encoding tag byte.
    #[inline]
    pub fn from_tag(tag: u8) -> Result<Self, SstError> {
        match tag {
            0 => Ok(IntEncoding::Raw),
            1 => Ok(IntEncoding::Rle),
            2 => Ok(IntEncoding::DeltaForBitpack),
            _ => Err(SstError::InvalidEncoding("unknown int64 column encoding")),
        }
    }
}

/// Encoding tag for dense-packed `Float64` columns.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FloatEncoding {
    /// Uncompressed little-endian IEEE 754 `f64::to_bits()`.
    Raw = 0,
    /// Bit-exact run-length encoded `(u64 bits, run_len)` pairs.
    Rle = 1,
}

impl FloatEncoding {
    /// Decode a float column encoding tag byte.
    #[inline]
    pub fn from_tag(tag: u8) -> Result<Self, SstError> {
        match tag {
            0 => Ok(FloatEncoding::Raw),
            1 => Ok(FloatEncoding::Rle),
            _ => Err(SstError::InvalidEncoding("unknown float64 column encoding")),
        }
    }
}

/// Encoding tag for dense-packed `Text` and `Blob` columns.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BytesEncoding {
    /// Length-prefixed raw byte sequences.
    Raw = 0,
    /// Dictionary of up to 255 distinct entries with bit-packed codes.
    Dict = 1,
    /// Front-coded shared-prefix delta encoding.
    PrefixDelta = 2,
}

impl BytesEncoding {
    /// Decode a bytes/text column encoding tag byte.
    #[inline]
    pub fn from_tag(tag: u8) -> Result<Self, SstError> {
        match tag {
            0 => Ok(BytesEncoding::Raw),
            1 => Ok(BytesEncoding::Dict),
            2 => Ok(BytesEncoding::PrefixDelta),
            _ => Err(SstError::InvalidEncoding("unknown bytes column encoding")),
        }
    }
}

/// Return the null bitmap byte length for `num_rows` (`ceil(num_rows / 8)`).
#[inline]
pub fn null_bitmap_len(num_rows: usize) -> usize {
    num_rows.div_ceil(8)
}

/// Return `true` if `row_idx` is marked present (bit = `1`) in `bitmap`.
#[inline]
pub fn is_present(bitmap: &[u8], row_idx: usize) -> bool {
    let byte_idx = row_idx >> 3;
    match bitmap.get(byte_idx) {
        Some(&b) => (b & (1u8 << (row_idx & 7))) != 0,
        None => false,
    }
}

/// Compute the dense-packed value index for `row_idx` (number of set bits strictly before `row_idx`).
///
/// Uses `u64::count_ones` over 8-byte words (at most 4 iterations for [`MAX_BLOCK_ROWS`] = 256).
#[inline]
pub fn dense_index(bitmap: &[u8], row_idx: usize) -> usize {
    let full_words = row_idx >> 6;
    let mut count = 0usize;
    let mut offset = 0usize;
    for _ in 0..full_words {
        if offset >= bitmap.len() {
            return count;
        }
        let end = bitmap.len().min(offset + 8);
        let word = read_le_u64_partial(&bitmap[offset..end]);
        count += word.count_ones() as usize;
        offset = end;
    }
    let rem_bits = row_idx & 63;
    if rem_bits > 0 && offset < bitmap.len() {
        let end = bitmap.len().min(offset + 8);
        let word = read_le_u64_partial(&bitmap[offset..end]);
        let mask = (1u64 << rem_bits) - 1;
        count += (word & mask).count_ones() as usize;
    }
    count
}

#[inline]
fn read_le_u64_partial(slice: &[u8]) -> u64 {
    let mut buf = [0u8; 8];
    let n = slice.len().min(8);
    buf[..n].copy_from_slice(&slice[..n]);
    u64::from_le_bytes(buf)
}

#[inline]
pub(crate) fn count_present(bitmap: &[u8]) -> usize {
    let mut count = 0usize;
    let mut offset = 0usize;
    while offset < bitmap.len() {
        let end = bitmap.len().min(offset + 8);
        count += read_le_u64_partial(&bitmap[offset..end]).count_ones() as usize;
        offset = end;
    }
    count
}

#[inline]
fn zigzag_encode(val: i64) -> u64 {
    ((val << 1) ^ (val >> 63)) as u64
}

#[inline]
fn zigzag_decode(val: u64) -> i64 {
    ((val >> 1) as i64) ^ (-((val & 1) as i64))
}

#[inline]
fn bits_required(max_val: u64) -> u8 {
    if max_val == 0 {
        0
    } else {
        (64 - max_val.leading_zeros()) as u8
    }
}

#[inline]
fn packed_byte_len(count: usize, bit_width: u8) -> Result<usize, SstError> {
    if bit_width > 64 {
        return Err(SstError::InvalidEncoding("bit width exceeds 64"));
    }
    let total_bits = count
        .checked_mul(bit_width as usize)
        .ok_or(SstError::InvalidEncoding("packed bit length overflow"))?;
    Ok(total_bits.div_ceil(8))
}

fn pack_bits(values: &[u64], bit_width: u8, out: &mut Vec<u8>) {
    if bit_width == 0 || values.is_empty() {
        return;
    }
    if bit_width == 64 {
        for &v in values {
            out.extend_from_slice(&v.to_le_bytes());
        }
        return;
    }
    let mut acc: u128 = 0;
    let mut bits_in_acc: u32 = 0;
    let width = bit_width as u32;
    let mask = (1u128 << width) - 1;
    for &v in values {
        acc |= (u128::from(v) & mask) << bits_in_acc;
        bits_in_acc += width;
        while bits_in_acc >= 8 {
            out.push(acc as u8);
            acc >>= 8;
            bits_in_acc -= 8;
        }
    }
    if bits_in_acc > 0 {
        out.push(acc as u8);
    }
}

#[inline]
fn unpack_bit_at(data: &[u8], index: usize, bit_width: u8) -> Result<u64, SstError> {
    if bit_width == 0 {
        return Ok(0);
    }
    if bit_width > 64 {
        return Err(SstError::InvalidEncoding("bit width exceeds 64"));
    }
    if bit_width == 64 {
        let start = index
            .checked_mul(8)
            .ok_or(SstError::InvalidEncoding("bit offset overflow"))?;
        let end = start
            .checked_add(8)
            .ok_or(SstError::InvalidEncoding("bit offset overflow"))?;
        let slice = data.get(start..end).ok_or(SstError::Truncated)?;
        return Ok(read_le_u64_partial(slice));
    }
    let bit_pos = index
        .checked_mul(bit_width as usize)
        .ok_or(SstError::InvalidEncoding("bit offset overflow"))?;
    let byte_pos = bit_pos >> 3;
    let bit_off = (bit_pos & 7) as u32;
    let bytes_needed = (bit_off as usize + bit_width as usize).div_ceil(8);
    let end = byte_pos
        .checked_add(bytes_needed)
        .ok_or(SstError::InvalidEncoding("bit offset overflow"))?;
    if end > data.len() {
        return Err(SstError::Truncated);
    }
    let mut acc = 0u128;
    for (i, &b) in data[byte_pos..end].iter().enumerate() {
        acc |= u128::from(b) << (i * 8);
    }
    let mask = (1u128 << bit_width) - 1;
    Ok(((acc >> bit_off) & mask) as u64)
}

#[inline]
pub(crate) fn get_varint_u64(data: &[u8], cursor: &mut usize) -> Result<u64, SstError> {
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
            return Ok(val);
        }
        shift += 7;
        if shift >= 70 {
            return Err(SstError::InvalidEncoding("varint too long"));
        }
    }
}

#[inline]
pub(crate) fn get_varint_usize(data: &[u8], cursor: &mut usize) -> Result<usize, SstError> {
    let val = get_varint_u64(data, cursor)?;
    usize::try_from(val).map_err(|_| SstError::InvalidEncoding("varint exceeds usize"))
}

#[inline]
fn read_le_u64(data: &[u8], cursor: &mut usize) -> Result<u64, SstError> {
    let end = cursor
        .checked_add(8)
        .ok_or(SstError::InvalidEncoding("offset overflow"))?;
    let slice = data.get(*cursor..end).ok_or(SstError::Truncated)?;
    *cursor = end;
    Ok(read_le_u64_partial(slice))
}

#[inline]
fn read_le_i64(data: &[u8], cursor: &mut usize) -> Result<i64, SstError> {
    read_le_u64(data, cursor).map(|v| v as i64)
}

#[inline]
fn read_u8(data: &[u8], cursor: &mut usize) -> Result<u8, SstError> {
    let b = *data.get(*cursor).ok_or(SstError::Truncated)?;
    *cursor += 1;
    Ok(b)
}

/// Encode a single typed column chunk into `out`.
///
/// Rejects any non-null value whose [`ColumnType`] does not match `col_type` with
/// [`SstError::InvalidEncoding`].
pub fn encode_column(
    col_type: ColumnType,
    values: &[Option<ColumnValue<'_>>],
    out: &mut Vec<u8>,
) -> Result<(), SstError> {
    let num_rows = values.len();
    let mut null_count = 0usize;
    for opt in values {
        match opt {
            Some(v) => {
                if v.column_type() != col_type {
                    return Err(SstError::InvalidEncoding("column value type mismatch"));
                }
            }
            None => null_count += 1,
        }
    }

    if num_rows == 0 {
        out.push(NullMode::AllPresent as u8);
        return Ok(());
    }
    if null_count == num_rows {
        out.push(NullMode::AllNull as u8);
        return Ok(());
    }
    if null_count == 0 {
        out.push(NullMode::AllPresent as u8);
    } else {
        out.push(NullMode::Bitmap as u8);
        let bitmap_len = null_bitmap_len(num_rows);
        let start = out.len();
        out.resize(start + bitmap_len, 0u8);
        for (i, opt) in values.iter().enumerate() {
            if opt.is_some() {
                out[start + (i >> 3)] |= 1u8 << (i & 7);
            }
        }
    }

    match col_type {
        ColumnType::Int64 => {
            let mut dense = Vec::with_capacity(num_rows - null_count);
            for opt in values {
                if let Some(ColumnValue::Int64(v)) = opt {
                    dense.push(*v);
                }
            }
            encode_int64_dense(&dense, out);
        }
        ColumnType::Float64 => {
            let mut dense = Vec::with_capacity(num_rows - null_count);
            for opt in values {
                if let Some(ColumnValue::Float64(v)) = opt {
                    dense.push(v.to_bits());
                }
            }
            encode_float64_dense(&dense, out);
        }
        ColumnType::Text => {
            let mut dense = Vec::with_capacity(num_rows - null_count);
            for opt in values {
                if let Some(ColumnValue::Text(s)) = opt {
                    dense.push(s.as_bytes());
                }
            }
            encode_bytes_dense(&dense, out);
        }
        ColumnType::Blob => {
            let mut dense = Vec::with_capacity(num_rows - null_count);
            for opt in values {
                if let Some(ColumnValue::Blob(b)) = opt {
                    dense.push(*b);
                }
            }
            encode_bytes_dense(&dense, out);
        }
    }
    Ok(())
}

fn encode_int64_dense(values: &[i64], out: &mut Vec<u8>) {
    // 1. Raw
    let mut raw = Vec::with_capacity(1 + values.len() * 8);
    raw.push(IntEncoding::Raw as u8);
    for &v in values {
        raw.extend_from_slice(&v.to_le_bytes());
    }

    // 2. RLE
    let mut rle = Vec::new();
    rle.push(IntEncoding::Rle as u8);
    let mut runs: Vec<(i64, u64)> = Vec::new();
    for &v in values {
        if let Some(last) = runs.last_mut() {
            if last.0 == v {
                last.1 += 1;
                continue;
            }
        }
        runs.push((v, 1));
    }
    put_varint(runs.len() as u64, &mut rle);
    for &(v, len) in &runs {
        rle.extend_from_slice(&v.to_le_bytes());
        put_varint(len, &mut rle);
    }

    // 3. Delta + ZigZag + FOR bitpack (wrapping arithmetic avoids overflow on MIN/MAX)
    let mut dfb = Vec::new();
    dfb.push(IntEncoding::DeltaForBitpack as u8);
    let base = values[0];
    dfb.extend_from_slice(&base.to_le_bytes());
    if values.len() > 1 {
        let mut zz_deltas = Vec::with_capacity(values.len() - 1);
        let mut min_zz = u64::MAX;
        let mut max_zz = 0u64;
        for w in values.windows(2) {
            let delta = w[1].wrapping_sub(w[0]);
            let zz = zigzag_encode(delta);
            if zz < min_zz {
                min_zz = zz;
            }
            if zz > max_zz {
                max_zz = zz;
            }
            zz_deltas.push(zz);
        }
        let span = max_zz.wrapping_sub(min_zz);
        let bit_width = bits_required(span);
        put_varint(min_zz, &mut dfb);
        dfb.push(bit_width);
        if bit_width > 0 {
            for z in &mut zz_deltas {
                *z = z.wrapping_sub(min_zz);
            }
            pack_bits(&zz_deltas, bit_width, &mut dfb);
        }
    }

    let best = if rle.len() <= raw.len() && rle.len() <= dfb.len() {
        &rle
    } else if dfb.len() <= raw.len() {
        &dfb
    } else {
        &raw
    };
    out.extend_from_slice(best);
}

fn encode_float64_dense(bits: &[u64], out: &mut Vec<u8>) {
    let mut raw = Vec::with_capacity(1 + bits.len() * 8);
    raw.push(FloatEncoding::Raw as u8);
    for &b in bits {
        raw.extend_from_slice(&b.to_le_bytes());
    }

    let mut rle = Vec::new();
    rle.push(FloatEncoding::Rle as u8);
    let mut runs: Vec<(u64, u64)> = Vec::new();
    for &b in bits {
        if let Some(last) = runs.last_mut() {
            if last.0 == b {
                last.1 += 1;
                continue;
            }
        }
        runs.push((b, 1));
    }
    put_varint(runs.len() as u64, &mut rle);
    for &(b, len) in &runs {
        rle.extend_from_slice(&b.to_le_bytes());
        put_varint(len, &mut rle);
    }

    if rle.len() < raw.len() {
        out.extend_from_slice(&rle);
    } else {
        out.extend_from_slice(&raw);
    }
}

fn encode_bytes_dense(values: &[&[u8]], out: &mut Vec<u8>) {
    // 1. Raw
    let mut raw = Vec::new();
    raw.push(BytesEncoding::Raw as u8);
    for &v in values {
        put_varint(v.len() as u64, &mut raw);
        raw.extend_from_slice(v);
    }

    // 2. PrefixDelta
    let mut prefix = Vec::new();
    prefix.push(BytesEncoding::PrefixDelta as u8);
    let mut prev: &[u8] = &[];
    for (i, &v) in values.iter().enumerate() {
        if i == 0 {
            put_varint(v.len() as u64, &mut prefix);
            prefix.extend_from_slice(v);
        } else {
            let shared = common_prefix_len(prev, v);
            let suffix = &v[shared..];
            put_varint(shared as u64, &mut prefix);
            put_varint(suffix.len() as u64, &mut prefix);
            prefix.extend_from_slice(suffix);
        }
        prev = v;
    }

    // 3. Dict (when distinct count <= 255)
    let dict_opt = try_encode_bytes_dict(values);

    let mut best = raw.as_slice();
    if prefix.len() < best.len() {
        best = prefix.as_slice();
    }
    if let Some(ref dict) = dict_opt {
        if dict.len() < best.len() {
            best = dict.as_slice();
        }
    }
    out.extend_from_slice(best);
}

fn try_encode_bytes_dict(values: &[&[u8]]) -> Option<Vec<u8>> {
    let mut dict: Vec<&[u8]> = Vec::new();
    let mut map: HashMap<&[u8], u64> = HashMap::new();
    let mut codes: Vec<u64> = Vec::with_capacity(values.len());
    for &v in values {
        if let Some(&code) = map.get(v) {
            codes.push(code);
        } else {
            if dict.len() >= MAX_DICT_ENTRIES {
                return None;
            }
            let code = dict.len() as u64;
            dict.push(v);
            map.insert(v, code);
            codes.push(code);
        }
    }
    let mut buf = Vec::new();
    buf.push(BytesEncoding::Dict as u8);
    buf.push(dict.len() as u8);
    for entry in &dict {
        put_varint(entry.len() as u64, &mut buf);
        buf.extend_from_slice(entry);
    }
    let code_width = if dict.len() <= 1 {
        0
    } else {
        bits_required((dict.len() - 1) as u64)
    };
    buf.push(code_width);
    if code_width > 0 {
        pack_bits(&codes, code_width, &mut buf);
    }
    Some(buf)
}

/// Decode all `num_rows` values from a single typed column buffer.
///
/// Enforces exact consumption of `buf` so corrupt trailing bytes are rejected.
pub fn decode_column(
    buf: &[u8],
    col_type: ColumnType,
    num_rows: usize,
) -> Result<Vec<Option<OwnedColumnValue>>, SstError> {
    let mut cursor = 0usize;
    let null_mode = NullMode::from_tag(read_u8(buf, &mut cursor)?)?;

    let (bitmap, present_count) = match null_mode {
        NullMode::AllPresent => (&[][..], num_rows),
        NullMode::AllNull => {
            if cursor != buf.len() {
                return Err(SstError::InvalidEncoding(
                    "unexpected trailing bytes in all-null column",
                ));
            }
            return Ok(vec![None; num_rows]);
        }
        NullMode::Bitmap => {
            let bmap = read_and_validate_bitmap(buf, &mut cursor, num_rows)?;
            let count = count_present(bmap);
            (bmap, count)
        }
    };

    if present_count == 0 {
        if cursor != buf.len() {
            return Err(SstError::InvalidEncoding(
                "unexpected trailing bytes in empty column",
            ));
        }
        return Ok(vec![None; num_rows]);
    }

    let payload = &buf[cursor..];
    let (dense_vals, consumed) = match col_type {
        ColumnType::Int64 => decode_int64_dense(payload, present_count)?,
        ColumnType::Float64 => decode_float64_dense(payload, present_count)?,
        ColumnType::Text => decode_bytes_dense(payload, present_count, true)?,
        ColumnType::Blob => decode_bytes_dense(payload, present_count, false)?,
    };
    if consumed != payload.len() {
        return Err(SstError::InvalidEncoding(
            "unexpected trailing bytes after column payload",
        ));
    }

    if null_mode == NullMode::AllPresent {
        return Ok(dense_vals.into_iter().map(Some).collect());
    }

    let mut out = Vec::new();
    out.try_reserve(num_rows)
        .map_err(|_| SstError::InvalidEncoding("column output allocation failed"))?;
    let mut iter = dense_vals.into_iter();
    for row_idx in 0..num_rows {
        if is_present(bitmap, row_idx) {
            let v = iter
                .next()
                .ok_or(SstError::InvalidEncoding("dense value count underflow"))?;
            out.push(Some(v));
        } else {
            out.push(None);
        }
    }
    Ok(out)
}

/// Decode a single row value at `row_idx` from a typed column buffer.
///
/// Uses the null bitmap's O(1) `u64::count_ones` popcount to map `row_idx` to its
/// dense value index without materializing the entire column.
pub fn decode_column_value(
    buf: &[u8],
    col_type: ColumnType,
    num_rows: usize,
    row_idx: usize,
) -> Result<Option<OwnedColumnValue>, SstError> {
    if row_idx >= num_rows {
        return Err(SstError::InvalidEncoding("row index out of bounds"));
    }
    let mut cursor = 0usize;
    let null_mode = NullMode::from_tag(read_u8(buf, &mut cursor)?)?;

    let (present_count, dense_idx) = match null_mode {
        NullMode::AllPresent => (num_rows, row_idx),
        NullMode::AllNull => return Ok(None),
        NullMode::Bitmap => {
            let bmap = read_and_validate_bitmap(buf, &mut cursor, num_rows)?;
            if !is_present(bmap, row_idx) {
                return Ok(None);
            }
            (count_present(bmap), dense_index(bmap, row_idx))
        }
    };

    if present_count == 0 {
        return Ok(None);
    }

    let payload = &buf[cursor..];
    let val = match col_type {
        ColumnType::Int64 => decode_int64_value(payload, present_count, dense_idx)?,
        ColumnType::Float64 => decode_float64_value(payload, present_count, dense_idx)?,
        ColumnType::Text => decode_bytes_value(payload, present_count, dense_idx, true)?,
        ColumnType::Blob => decode_bytes_value(payload, present_count, dense_idx, false)?,
    };
    Ok(Some(val))
}

pub(crate) fn read_and_validate_bitmap<'a>(
    buf: &'a [u8],
    cursor: &mut usize,
    num_rows: usize,
) -> Result<&'a [u8], SstError> {
    let bitmap_len = null_bitmap_len(num_rows);
    let end = cursor
        .checked_add(bitmap_len)
        .ok_or(SstError::InvalidEncoding("bitmap length overflow"))?;
    let bmap = buf.get(*cursor..end).ok_or(SstError::Truncated)?;
    let rem = num_rows & 7;
    if rem != 0 && bitmap_len > 0 {
        let unused_mask = !((1u8 << rem) - 1);
        if (bmap[bitmap_len - 1] & unused_mask) != 0 {
            return Err(SstError::InvalidEncoding(
                "non-zero trailing null bitmap bits",
            ));
        }
    }
    *cursor = end;
    Ok(bmap)
}

fn decode_int64_dense(
    payload: &[u8],
    count: usize,
) -> Result<(Vec<OwnedColumnValue>, usize), SstError> {
    let mut cursor = 0usize;
    let enc = IntEncoding::from_tag(read_u8(payload, &mut cursor)?)?;
    let mut out = Vec::new();
    out.try_reserve(count)
        .map_err(|_| SstError::InvalidEncoding("int64 output allocation failed"))?;

    match enc {
        IntEncoding::Raw => {
            let need = count
                .checked_mul(8)
                .ok_or(SstError::InvalidEncoding("int64 raw length overflow"))?;
            let end = cursor
                .checked_add(need)
                .ok_or(SstError::InvalidEncoding("int64 raw offset overflow"))?;
            if end > payload.len() {
                return Err(SstError::Truncated);
            }
            for _ in 0..count {
                out.push(OwnedColumnValue::Int64(read_le_i64(payload, &mut cursor)?));
            }
        }
        IntEncoding::Rle => {
            let num_runs = get_varint_usize(payload, &mut cursor)?;
            let mut decoded = 0usize;
            for _ in 0..num_runs {
                let val = read_le_i64(payload, &mut cursor)?;
                let run_len = get_varint_usize(payload, &mut cursor)?;
                if run_len == 0 {
                    return Err(SstError::InvalidEncoding("zero-length RLE run"));
                }
                let next_decoded = decoded
                    .checked_add(run_len)
                    .ok_or(SstError::InvalidEncoding("RLE count overflow"))?;
                if next_decoded > count {
                    return Err(SstError::InvalidEncoding("RLE run exceeds row count"));
                }
                for _ in 0..run_len {
                    out.push(OwnedColumnValue::Int64(val));
                }
                decoded = next_decoded;
            }
            if decoded != count {
                return Err(SstError::InvalidEncoding("RLE total mismatches row count"));
            }
        }
        IntEncoding::DeltaForBitpack => {
            let mut cur = read_le_i64(payload, &mut cursor)?;
            out.push(OwnedColumnValue::Int64(cur));
            if count > 1 {
                let min_zz = get_varint_u64(payload, &mut cursor)?;
                let bit_width = read_u8(payload, &mut cursor)?;
                let deltas = count - 1;
                let packed_len = packed_byte_len(deltas, bit_width)?;
                let end = cursor
                    .checked_add(packed_len)
                    .ok_or(SstError::InvalidEncoding("packed offset overflow"))?;
                let packed = payload.get(cursor..end).ok_or(SstError::Truncated)?;
                for i in 0..deltas {
                    let off = unpack_bit_at(packed, i, bit_width)?;
                    let zz = min_zz.wrapping_add(off);
                    let delta = zigzag_decode(zz);
                    cur = cur.wrapping_add(delta);
                    out.push(OwnedColumnValue::Int64(cur));
                }
                cursor = end;
            }
        }
    }
    Ok((out, cursor))
}

fn decode_int64_value(
    payload: &[u8],
    count: usize,
    dense_idx: usize,
) -> Result<OwnedColumnValue, SstError> {
    let mut cursor = 0usize;
    let enc = IntEncoding::from_tag(read_u8(payload, &mut cursor)?)?;
    match enc {
        IntEncoding::Raw => {
            let off = dense_idx
                .checked_mul(8)
                .and_then(|n| cursor.checked_add(n))
                .ok_or(SstError::InvalidEncoding("int64 raw offset overflow"))?;
            let mut c = off;
            Ok(OwnedColumnValue::Int64(read_le_i64(payload, &mut c)?))
        }
        IntEncoding::Rle => {
            let num_runs = get_varint_usize(payload, &mut cursor)?;
            let mut pos = 0usize;
            for _ in 0..num_runs {
                let val = read_le_i64(payload, &mut cursor)?;
                let run_len = get_varint_usize(payload, &mut cursor)?;
                if run_len == 0 {
                    return Err(SstError::InvalidEncoding("zero-length RLE run"));
                }
                let next_pos = pos
                    .checked_add(run_len)
                    .ok_or(SstError::InvalidEncoding("RLE count overflow"))?;
                if next_pos > count {
                    return Err(SstError::InvalidEncoding("RLE run exceeds row count"));
                }
                if dense_idx < next_pos {
                    return Ok(OwnedColumnValue::Int64(val));
                }
                pos = next_pos;
            }
            Err(SstError::InvalidEncoding("RLE total mismatches row count"))
        }
        IntEncoding::DeltaForBitpack => {
            let mut cur = read_le_i64(payload, &mut cursor)?;
            if dense_idx == 0 {
                return Ok(OwnedColumnValue::Int64(cur));
            }
            let min_zz = get_varint_u64(payload, &mut cursor)?;
            let bit_width = read_u8(payload, &mut cursor)?;
            let deltas = count - 1;
            let packed_len = packed_byte_len(deltas, bit_width)?;
            let end = cursor
                .checked_add(packed_len)
                .ok_or(SstError::InvalidEncoding("packed offset overflow"))?;
            let packed = payload.get(cursor..end).ok_or(SstError::Truncated)?;
            for i in 0..dense_idx {
                let off = unpack_bit_at(packed, i, bit_width)?;
                let zz = min_zz.wrapping_add(off);
                let delta = zigzag_decode(zz);
                cur = cur.wrapping_add(delta);
            }
            Ok(OwnedColumnValue::Int64(cur))
        }
    }
}

fn decode_float64_dense(
    payload: &[u8],
    count: usize,
) -> Result<(Vec<OwnedColumnValue>, usize), SstError> {
    let mut cursor = 0usize;
    let enc = FloatEncoding::from_tag(read_u8(payload, &mut cursor)?)?;
    let mut out = Vec::new();
    out.try_reserve(count)
        .map_err(|_| SstError::InvalidEncoding("float64 output allocation failed"))?;

    match enc {
        FloatEncoding::Raw => {
            let need = count
                .checked_mul(8)
                .ok_or(SstError::InvalidEncoding("float64 raw length overflow"))?;
            let end = cursor
                .checked_add(need)
                .ok_or(SstError::InvalidEncoding("float64 raw offset overflow"))?;
            if end > payload.len() {
                return Err(SstError::Truncated);
            }
            for _ in 0..count {
                out.push(OwnedColumnValue::Float64(f64::from_bits(read_le_u64(
                    payload,
                    &mut cursor,
                )?)));
            }
        }
        FloatEncoding::Rle => {
            let num_runs = get_varint_usize(payload, &mut cursor)?;
            let mut decoded = 0usize;
            for _ in 0..num_runs {
                let bits = read_le_u64(payload, &mut cursor)?;
                let run_len = get_varint_usize(payload, &mut cursor)?;
                if run_len == 0 {
                    return Err(SstError::InvalidEncoding("zero-length RLE run"));
                }
                let next_decoded = decoded
                    .checked_add(run_len)
                    .ok_or(SstError::InvalidEncoding("RLE count overflow"))?;
                if next_decoded > count {
                    return Err(SstError::InvalidEncoding("RLE run exceeds row count"));
                }
                let f = f64::from_bits(bits);
                for _ in 0..run_len {
                    out.push(OwnedColumnValue::Float64(f));
                }
                decoded = next_decoded;
            }
            if decoded != count {
                return Err(SstError::InvalidEncoding("RLE total mismatches row count"));
            }
        }
    }
    Ok((out, cursor))
}

fn decode_float64_value(
    payload: &[u8],
    count: usize,
    dense_idx: usize,
) -> Result<OwnedColumnValue, SstError> {
    let mut cursor = 0usize;
    let enc = FloatEncoding::from_tag(read_u8(payload, &mut cursor)?)?;
    match enc {
        FloatEncoding::Raw => {
            let off = dense_idx
                .checked_mul(8)
                .and_then(|n| cursor.checked_add(n))
                .ok_or(SstError::InvalidEncoding("float64 raw offset overflow"))?;
            let mut c = off;
            Ok(OwnedColumnValue::Float64(f64::from_bits(read_le_u64(
                payload, &mut c,
            )?)))
        }
        FloatEncoding::Rle => {
            let num_runs = get_varint_usize(payload, &mut cursor)?;
            let mut pos = 0usize;
            for _ in 0..num_runs {
                let bits = read_le_u64(payload, &mut cursor)?;
                let run_len = get_varint_usize(payload, &mut cursor)?;
                if run_len == 0 {
                    return Err(SstError::InvalidEncoding("zero-length RLE run"));
                }
                let next_pos = pos
                    .checked_add(run_len)
                    .ok_or(SstError::InvalidEncoding("RLE count overflow"))?;
                if next_pos > count {
                    return Err(SstError::InvalidEncoding("RLE run exceeds row count"));
                }
                if dense_idx < next_pos {
                    return Ok(OwnedColumnValue::Float64(f64::from_bits(bits)));
                }
                pos = next_pos;
            }
            Err(SstError::InvalidEncoding("RLE total mismatches row count"))
        }
    }
}

#[inline]
fn bytes_to_value(bytes: &[u8], is_text: bool) -> Result<OwnedColumnValue, SstError> {
    if is_text {
        let s = std::str::from_utf8(bytes)
            .map_err(|_| SstError::InvalidEncoding("invalid UTF-8 in text column"))?;
        Ok(OwnedColumnValue::Text(s.to_owned()))
    } else {
        Ok(OwnedColumnValue::Blob(bytes.to_vec()))
    }
}

#[inline]
fn read_len_prefixed_slice<'a>(
    payload: &'a [u8],
    cursor: &mut usize,
) -> Result<&'a [u8], SstError> {
    let len = get_varint_usize(payload, cursor)?;
    if len > MAX_VALUE_BYTES {
        return Err(SstError::InvalidEncoding("column value exceeds size limit"));
    }
    let end = cursor
        .checked_add(len)
        .ok_or(SstError::InvalidEncoding("value offset overflow"))?;
    let slice = payload.get(*cursor..end).ok_or(SstError::Truncated)?;
    *cursor = end;
    Ok(slice)
}

fn decode_bytes_dense(
    payload: &[u8],
    count: usize,
    is_text: bool,
) -> Result<(Vec<OwnedColumnValue>, usize), SstError> {
    let mut cursor = 0usize;
    let enc = BytesEncoding::from_tag(read_u8(payload, &mut cursor)?)?;
    let mut out = Vec::new();
    out.try_reserve(count)
        .map_err(|_| SstError::InvalidEncoding("bytes output allocation failed"))?;

    match enc {
        BytesEncoding::Raw => {
            for _ in 0..count {
                let slice = read_len_prefixed_slice(payload, &mut cursor)?;
                out.push(bytes_to_value(slice, is_text)?);
            }
        }
        BytesEncoding::Dict => {
            let dict_len = read_u8(payload, &mut cursor)? as usize;
            if dict_len == 0 {
                return Err(SstError::InvalidEncoding("empty dictionary"));
            }
            let mut dict: Vec<&[u8]> = Vec::new();
            dict.try_reserve(dict_len)
                .map_err(|_| SstError::InvalidEncoding("dictionary allocation failed"))?;
            for _ in 0..dict_len {
                let slice = read_len_prefixed_slice(payload, &mut cursor)?;
                if is_text && std::str::from_utf8(slice).is_err() {
                    return Err(SstError::InvalidEncoding(
                        "invalid UTF-8 in text dictionary",
                    ));
                }
                dict.push(slice);
            }
            let code_width = read_u8(payload, &mut cursor)?;
            if code_width > 8 {
                return Err(SstError::InvalidEncoding("dictionary code width exceeds 8"));
            }
            let packed_len = packed_byte_len(count, code_width)?;
            let end = cursor
                .checked_add(packed_len)
                .ok_or(SstError::InvalidEncoding("dict codes offset overflow"))?;
            let packed = payload.get(cursor..end).ok_or(SstError::Truncated)?;
            for i in 0..count {
                let code = unpack_bit_at(packed, i, code_width)? as usize;
                let entry = dict
                    .get(code)
                    .ok_or(SstError::InvalidEncoding("dictionary code out of range"))?;
                out.push(bytes_to_value(entry, is_text)?);
            }
            cursor = end;
        }
        BytesEncoding::PrefixDelta => {
            let mut scratch: Vec<u8> = Vec::new();
            for i in 0..count {
                if i == 0 {
                    let first = read_len_prefixed_slice(payload, &mut cursor)?;
                    scratch.clear();
                    scratch.extend_from_slice(first);
                } else {
                    let shared = get_varint_usize(payload, &mut cursor)?;
                    if shared > scratch.len() {
                        return Err(SstError::InvalidEncoding(
                            "prefix-delta shared length exceeds previous value",
                        ));
                    }
                    let suffix = read_len_prefixed_slice(payload, &mut cursor)?;
                    let new_len = shared
                        .checked_add(suffix.len())
                        .ok_or(SstError::InvalidEncoding("prefix-delta length overflow"))?;
                    if new_len > MAX_VALUE_BYTES {
                        return Err(SstError::InvalidEncoding("column value exceeds size limit"));
                    }
                    scratch.truncate(shared);
                    scratch.extend_from_slice(suffix);
                }
                out.push(bytes_to_value(&scratch, is_text)?);
            }
        }
    }
    Ok((out, cursor))
}

/// Decode a non-null `ColumnType::Blob` column directly into flat `(vals, offs)` buffers.
///
/// Enforces `NullMode::AllPresent`, [`MAX_VALUE_BYTES`], checked arithmetic, and exact
/// consumption of `buf` with zero per-row `Vec<u8>` allocations.
pub fn decode_blob_column_flat(buf: &[u8], num_rows: usize) -> Result<(Vec<u8>, Vec<u32>), SstError> {
    let mut cursor = 0usize;
    let null_mode = NullMode::from_tag(read_u8(buf, &mut cursor)?)?;
    if null_mode != NullMode::AllPresent {
        return Err(SstError::InvalidEncoding(
            "expected all-present null mode for raw blob column",
        ));
    }
    let payload = &buf[cursor..];
    if num_rows == 0 {
        if !payload.is_empty() {
            return Err(SstError::InvalidEncoding(
                "unexpected trailing bytes in empty blob column",
            ));
        }
        return Ok((Vec::new(), vec![0u32]));
    }

    let mut pcur = 0usize;
    let enc = BytesEncoding::from_tag(read_u8(payload, &mut pcur)?)?;
    let mut vals = Vec::new();
    let mut offs = Vec::new();
    let offs_cap = num_rows
        .checked_add(1)
        .ok_or(SstError::InvalidEncoding("blob row count overflow"))?;
    offs.try_reserve(offs_cap)
        .map_err(|_| SstError::InvalidEncoding("blob offsets allocation failed"))?;
    offs.push(0u32);

    match enc {
        BytesEncoding::Raw => {
            for _ in 0..num_rows {
                let slice = read_len_prefixed_slice(payload, &mut pcur)?;
                vals.extend_from_slice(slice);
                let off = u32::try_from(vals.len())
                    .map_err(|_| SstError::InvalidEncoding("raw value buffer exceeds 4 GiB"))?;
                offs.push(off);
            }
        }
        BytesEncoding::Dict => {
            let dict_len = read_u8(payload, &mut pcur)? as usize;
            if dict_len == 0 {
                return Err(SstError::InvalidEncoding("empty dictionary"));
            }
            let mut dict: Vec<&[u8]> = Vec::new();
            dict.try_reserve(dict_len)
                .map_err(|_| SstError::InvalidEncoding("dictionary allocation failed"))?;
            for _ in 0..dict_len {
                let slice = read_len_prefixed_slice(payload, &mut pcur)?;
                dict.push(slice);
            }
            let code_width = read_u8(payload, &mut pcur)?;
            if code_width > 8 {
                return Err(SstError::InvalidEncoding("dictionary code width exceeds 8"));
            }
            let packed_len = packed_byte_len(num_rows, code_width)?;
            let end = pcur
                .checked_add(packed_len)
                .ok_or(SstError::InvalidEncoding("dict codes offset overflow"))?;
            let packed = payload.get(pcur..end).ok_or(SstError::Truncated)?;
            for i in 0..num_rows {
                let code = unpack_bit_at(packed, i, code_width)? as usize;
                let entry = dict
                    .get(code)
                    .ok_or(SstError::InvalidEncoding("dictionary code out of range"))?;
                vals.extend_from_slice(entry);
                let off = u32::try_from(vals.len())
                    .map_err(|_| SstError::InvalidEncoding("raw value buffer exceeds 4 GiB"))?;
                offs.push(off);
            }
            pcur = end;
        }
        BytesEncoding::PrefixDelta => {
            let mut prev_start = 0usize;
            let mut prev_len = 0usize;
            for i in 0..num_rows {
                let cur_start = vals.len();
                if i == 0 {
                    let first = read_len_prefixed_slice(payload, &mut pcur)?;
                    vals.extend_from_slice(first);
                } else {
                    let shared = get_varint_usize(payload, &mut pcur)?;
                    if shared > prev_len {
                        return Err(SstError::InvalidEncoding(
                            "prefix-delta shared length exceeds previous value",
                        ));
                    }
                    let suffix = read_len_prefixed_slice(payload, &mut pcur)?;
                    let new_len = shared
                        .checked_add(suffix.len())
                        .ok_or(SstError::InvalidEncoding("prefix-delta length overflow"))?;
                    if new_len > MAX_VALUE_BYTES {
                        return Err(SstError::InvalidEncoding("column value exceeds size limit"));
                    }
                    let total_needed = cur_start
                        .checked_add(new_len)
                        .ok_or(SstError::InvalidEncoding("raw value buffer overflow"))?;
                    if total_needed > u32::MAX as usize {
                        return Err(SstError::InvalidEncoding("raw value buffer exceeds 4 GiB"));
                    }
                    if shared > 0 {
                        vals.extend_from_within(prev_start..prev_start + shared);
                    }
                    vals.extend_from_slice(suffix);
                }
                let off = u32::try_from(vals.len())
                    .map_err(|_| SstError::InvalidEncoding("raw value buffer exceeds 4 GiB"))?;
                offs.push(off);
                prev_start = cur_start;
                prev_len = vals.len() - cur_start;
            }
        }
    }

    if pcur != payload.len() {
        return Err(SstError::InvalidEncoding(
            "unexpected trailing bytes after column payload",
        ));
    }
    Ok((vals, offs))
}

fn decode_bytes_value(
    payload: &[u8],
    count: usize,
    dense_idx: usize,
    is_text: bool,
) -> Result<OwnedColumnValue, SstError> {
    let mut cursor = 0usize;
    let enc = BytesEncoding::from_tag(read_u8(payload, &mut cursor)?)?;
    match enc {
        BytesEncoding::Raw => {
            for i in 0..=dense_idx {
                let slice = read_len_prefixed_slice(payload, &mut cursor)?;
                if i == dense_idx {
                    return bytes_to_value(slice, is_text);
                }
            }
            Err(SstError::InvalidEncoding("bytes row index out of range"))
        }
        BytesEncoding::Dict => {
            let dict_len = read_u8(payload, &mut cursor)? as usize;
            if dict_len == 0 {
                return Err(SstError::InvalidEncoding("empty dictionary"));
            }
            let mut dict: Vec<&[u8]> = Vec::new();
            dict.try_reserve(dict_len)
                .map_err(|_| SstError::InvalidEncoding("dictionary allocation failed"))?;
            for _ in 0..dict_len {
                dict.push(read_len_prefixed_slice(payload, &mut cursor)?);
            }
            let code_width = read_u8(payload, &mut cursor)?;
            if code_width > 8 {
                return Err(SstError::InvalidEncoding("dictionary code width exceeds 8"));
            }
            let packed_len = packed_byte_len(count, code_width)?;
            let end = cursor
                .checked_add(packed_len)
                .ok_or(SstError::InvalidEncoding("dict codes offset overflow"))?;
            let packed = payload.get(cursor..end).ok_or(SstError::Truncated)?;
            let code = unpack_bit_at(packed, dense_idx, code_width)? as usize;
            let entry = dict
                .get(code)
                .ok_or(SstError::InvalidEncoding("dictionary code out of range"))?;
            bytes_to_value(entry, is_text)
        }
        BytesEncoding::PrefixDelta => {
            let mut scratch: Vec<u8> = Vec::new();
            for i in 0..=dense_idx {
                if i == 0 {
                    let first = read_len_prefixed_slice(payload, &mut cursor)?;
                    scratch.clear();
                    scratch.extend_from_slice(first);
                } else {
                    let shared = get_varint_usize(payload, &mut cursor)?;
                    if shared > scratch.len() {
                        return Err(SstError::InvalidEncoding(
                            "prefix-delta shared length exceeds previous value",
                        ));
                    }
                    let suffix = read_len_prefixed_slice(payload, &mut cursor)?;
                    let new_len = shared
                        .checked_add(suffix.len())
                        .ok_or(SstError::InvalidEncoding("prefix-delta length overflow"))?;
                    if new_len > MAX_VALUE_BYTES {
                        return Err(SstError::InvalidEncoding("column value exceeds size limit"));
                    }
                    scratch.truncate(shared);
                    scratch.extend_from_slice(suffix);
                }
            }
            bytes_to_value(&scratch, is_text)
        }
    }
}
