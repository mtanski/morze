//! Order-preserving (`memcomparable`) SQLite key encoding.
//!
//! Tag assignment (matches SQLite storage-class order):
//! - `0x00`: `NULL` (no payload)
//! - `0x01`: Numeric (`i64` / `f64`), exact cross-type order with full `i64`
//!   precision (`-Inf < neg < -0.0 == +0.0 < pos < +Inf`, `1 == 1.0`).
//! - `0x02`: `TEXT` (binary or ASCII-lowercased for `COLLATE NOCASE`),
//!   `0x00` escaped as `0x00 0xFF`, terminated by `0x00 0x01`.
//! - `0x03`: `BLOB`, `0x00` escaped as `0x00 0xFF`, terminated by `0x00 0x01`.
//!
//! For `DESC` columns, every encoded byte (tag + payload + terminator) is
//! bitwise-inverted (`b ^ 0xFF`), preserving prefix-freeness and reversing
//! bytewise lexicographic order.

use thiserror::Error;
use xxhash_rust::xxh3::xxh3_64;

pub const TAG_NULL: u8 = 0x00;
pub const TAG_NUM: u8 = 0x01;
pub const TAG_TEXT: u8 = 0x02;
pub const TAG_BLOB: u8 = 0x03;

const NUM_NEG_INF: u8 = 0x00;
const NUM_NEG_FINITE: u8 = 0x01;
const NUM_ZERO: u8 = 0x02;
const NUM_POS_FINITE: u8 = 0x03;
const NUM_POS_INF: u8 = 0x04;

/// Bias added to the binary exponent `exp = floor(log2(|x|))` so every
/// finite `f64` (down to subnormal `2^-1074`) and `i64` (`2^63`) maps to a
/// strictly positive `u16`.
const EXP_BIAS: i32 = 2048;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Collation {
    #[default]
    Binary,
    NoCase,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct KeySpec {
    pub desc: bool,
    pub collation: Collation,
}

impl KeySpec {
    pub const fn asc() -> Self {
        Self {
            desc: false,
            collation: Collation::Binary,
        }
    }

    pub const fn desc() -> Self {
        Self {
            desc: true,
            collation: Collation::Binary,
        }
    }

    pub const fn with_collation(mut self, collation: Collation) -> Self {
        self.collation = collation;
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum KeyCol<'a> {
    Null,
    Int(i64),
    Real(f64),
    Text(&'a str),
    Blob(&'a [u8]),
}

#[derive(Debug, Clone, PartialEq)]
pub enum OwnedKeyCol {
    Null,
    Int(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum KeyError {
    #[error("truncated memcomparable key")]
    Truncated,
    #[error("invalid type tag: 0x{0:02x}")]
    InvalidTag(u8),
    #[error("invalid numeric sub-tag: 0x{0:02x}")]
    InvalidNumeric(u8),
    #[error("invalid escape byte after 0x00: 0x{0:02x}")]
    InvalidEscape(u8),
    #[error("invalid UTF-8 in decoded TEXT key column")]
    InvalidUtf8,
    #[error("invalid key encoding: {0}")]
    InvalidEncoding(&'static str),
}

#[inline]
fn invert_range(out: &mut [u8]) {
    for b in out {
        *b ^= 0xFF;
    }
}

/// Decompose a nonzero finite `i64` into `(is_neg, exp, mant)` where
/// `|x| = mant * 2^(exp - 63)` and `mant` has bit 63 set.
#[inline]
fn decompose_i64(v: i64) -> (bool, i32, u64) {
    debug_assert!(v != 0);
    let is_neg = v < 0;
    let mag = v.unsigned_abs();
    let lz = mag.leading_zeros();
    let mant = mag << lz;
    let exp = 63 - lz as i32;
    (is_neg, exp, mant)
}

/// Decompose a nonzero finite `f64` into `(is_neg, exp, mant)` where
/// `|x| = mant * 2^(exp - 63)` and `mant` has bit 63 set.
#[inline]
fn decompose_f64(v: f64) -> (bool, i32, u64) {
    debug_assert!(v.is_finite() && v != 0.0);
    let is_neg = v.is_sign_negative();
    let bits = v.abs().to_bits();
    let raw_exp = ((bits >> 52) & 0x7FF) as i32;
    let frac = bits & ((1u64 << 52) - 1);
    if raw_exp == 0 {
        let lz = frac.leading_zeros();
        let mant = frac << lz;
        let exp = -1074 + (63 - lz as i32);
        (is_neg, exp, mant)
    } else {
        let sig = (1u64 << 52) | frac;
        let mant = sig << 11;
        let exp = raw_exp - 1023;
        (is_neg, exp, mant)
    }
}

#[inline]
fn encode_finite_num(out: &mut Vec<u8>, is_neg: bool, exp: i32, mant: u64) {
    let biased = (exp + EXP_BIAS) as u16;
    out.push(TAG_NUM);
    if is_neg {
        out.push(NUM_NEG_FINITE);
        out.extend_from_slice(&(!biased).to_be_bytes());
        out.extend_from_slice(&(!mant).to_be_bytes());
    } else {
        out.push(NUM_POS_FINITE);
        out.extend_from_slice(&biased.to_be_bytes());
        out.extend_from_slice(&mant.to_be_bytes());
    }
}

#[inline]
fn encode_escaped_bytes(out: &mut Vec<u8>, tag: u8, bytes: &[u8], ascii_lower: bool) {
    out.push(tag);
    for &raw in bytes {
        let b = if ascii_lower {
            raw.to_ascii_lowercase()
        } else {
            raw
        };
        if b == 0x00 {
            out.push(0x00);
            out.push(0xFF);
        } else {
            out.push(b);
        }
    }
    out.push(0x00);
    out.push(0x01);
}

/// Encode a single column value with its [`KeySpec`] into `out`.
pub fn encode_col_into(out: &mut Vec<u8>, col: &KeyCol<'_>, spec: KeySpec) {
    let start = out.len();
    match *col {
        KeyCol::Null => out.push(TAG_NULL),
        KeyCol::Int(0) => {
            out.push(TAG_NUM);
            out.push(NUM_ZERO);
        }
        KeyCol::Int(v) => {
            let (is_neg, exp, mant) = decompose_i64(v);
            encode_finite_num(out, is_neg, exp, mant);
        }
        KeyCol::Real(v) if v.is_nan() => out.push(TAG_NULL),
        KeyCol::Real(v) if v == 0.0 => {
            out.push(TAG_NUM);
            out.push(NUM_ZERO);
        }
        KeyCol::Real(v) if v.is_infinite() => {
            out.push(TAG_NUM);
            out.push(if v.is_sign_negative() {
                NUM_NEG_INF
            } else {
                NUM_POS_INF
            });
        }
        KeyCol::Real(v) => {
            let (is_neg, exp, mant) = decompose_f64(v);
            encode_finite_num(out, is_neg, exp, mant);
        }
        KeyCol::Text(s) => {
            let ascii_lower = spec.collation == Collation::NoCase;
            encode_escaped_bytes(out, TAG_TEXT, s.as_bytes(), ascii_lower);
        }
        KeyCol::Blob(b) => encode_escaped_bytes(out, TAG_BLOB, b, false),
    }
    if spec.desc {
        invert_range(&mut out[start..]);
    }
}

/// Encode a composite key into `out`.
///
/// If `specs` is shorter than `cols`, remaining columns default to
/// `KeySpec::asc()`.
pub fn encode_key_into(out: &mut Vec<u8>, cols: &[KeyCol<'_>], specs: &[KeySpec]) {
    for (i, col) in cols.iter().enumerate() {
        let spec = specs.get(i).copied().unwrap_or_default();
        encode_col_into(out, col, spec);
    }
}

/// Encode a composite key into a new `Vec<u8>`.
pub fn encode_key(cols: &[KeyCol<'_>], specs: &[KeySpec]) -> Vec<u8> {
    let mut out = Vec::with_capacity(cols.len() * 10);
    encode_key_into(&mut out, cols, specs);
    out
}

fn decode_escaped_bytes(
    input: &[u8],
    pos: &mut usize,
    desc: bool,
) -> Result<Vec<u8>, KeyError> {
    let xor = if desc { 0xFF } else { 0x00 };
    let mut out = Vec::new();
    loop {
        if *pos >= input.len() {
            return Err(KeyError::Truncated);
        }
        let b = input[*pos] ^ xor;
        *pos += 1;
        if b == 0x00 {
            if *pos >= input.len() {
                return Err(KeyError::Truncated);
            }
            let next = input[*pos] ^ xor;
            *pos += 1;
            match next {
                0xFF => out.push(0x00),
                0x01 => return Ok(out),
                other => return Err(KeyError::InvalidEscape(other)),
            }
        } else {
            out.push(b);
        }
    }
}

fn reconstruct_num(is_neg: bool, exp: i32, mant: u64) -> Result<OwnedKeyCol, KeyError> {
    // Exact integer check: value is mant * 2^(exp - 63).
    if exp >= 0 && exp <= 63 {
        let shift = 63 - exp as u32;
        let low_mask = if shift == 64 { u64::MAX } else { (1u64 << shift) - 1 };
        if (mant & low_mask) == 0 {
            let mag = mant >> shift;
            if !is_neg && mag <= i64::MAX as u64 {
                return Ok(OwnedKeyCol::Int(mag as i64));
            }
            if is_neg {
                if mag == (1u64 << 63) {
                    return Ok(OwnedKeyCol::Int(i64::MIN));
                }
                if mag <= i64::MAX as u64 {
                    return Ok(OwnedKeyCol::Int(-(mag as i64)));
                }
            }
        }
    }

    // Reconstruct IEEE-754 f64.
    let sign = if is_neg { 1u64 << 63 } else { 0 };
    let bits = if exp >= -1022 {
        let raw_exp = (exp + 1023) as u64;
        if raw_exp >= 0x7FF {
            return Err(KeyError::InvalidNumeric(raw_exp as u8));
        }
        let frac = (mant >> 11) & ((1u64 << 52) - 1);
        sign | (raw_exp << 52) | frac
    } else {
        let right = (-1022 - exp + 11) as u32;
        if right >= 64 {
            return Err(KeyError::InvalidNumeric(0xFF));
        }
        let frac = mant >> right;
        sign | frac
    };
    Ok(OwnedKeyCol::Real(f64::from_bits(bits)))
}

/// Decode a composite key encoded with `specs`.
pub fn decode_key(input: &[u8], specs: &[KeySpec]) -> Result<Vec<OwnedKeyCol>, KeyError> {
    let mut pos = 0usize;
    let mut out = Vec::with_capacity(specs.len());
    for spec in specs {
        if pos >= input.len() {
            return Err(KeyError::Truncated);
        }
        let xor = if spec.desc { 0xFF } else { 0x00 };
        let tag = input[pos] ^ xor;
        pos += 1;
        let col = match tag {
            TAG_NULL => OwnedKeyCol::Null,
            TAG_NUM => {
                if pos >= input.len() {
                    return Err(KeyError::Truncated);
                }
                let sub = input[pos] ^ xor;
                pos += 1;
                match sub {
                    NUM_NEG_INF => OwnedKeyCol::Real(f64::NEG_INFINITY),
                    NUM_ZERO => OwnedKeyCol::Int(0),
                    NUM_POS_INF => OwnedKeyCol::Real(f64::INFINITY),
                    NUM_NEG_FINITE | NUM_POS_FINITE => {
                        if pos + 10 > input.len() {
                            return Err(KeyError::Truncated);
                        }
                        let mut eb = [0u8; 2];
                        let mut mb = [0u8; 8];
                        for (i, dst) in eb.iter_mut().enumerate() {
                            *dst = input[pos + i] ^ xor;
                        }
                        for (i, dst) in mb.iter_mut().enumerate() {
                            *dst = input[pos + 2 + i] ^ xor;
                        }
                        pos += 10;
                        let is_neg = sub == NUM_NEG_FINITE;
                        let raw_biased = u16::from_be_bytes(eb);
                        let raw_mant = u64::from_be_bytes(mb);
                        let biased = if is_neg { !raw_biased } else { raw_biased };
                        let mant = if is_neg { !raw_mant } else { raw_mant };
                        let exp = biased as i32 - EXP_BIAS;
                        reconstruct_num(is_neg, exp, mant)?
                    }
                    other => return Err(KeyError::InvalidNumeric(other)),
                }
            }
            TAG_TEXT => {
                let bytes = decode_escaped_bytes(input, &mut pos, spec.desc)?;
                let s = String::from_utf8(bytes).map_err(|_| KeyError::InvalidUtf8)?;
                OwnedKeyCol::Text(s)
            }
            TAG_BLOB => {
                let bytes = decode_escaped_bytes(input, &mut pos, spec.desc)?;
                OwnedKeyCol::Blob(bytes)
            }
            other => return Err(KeyError::InvalidTag(other)),
        };
        out.push(col);
    }
    Ok(out)
}

/// Advance past `num_cols` memcomparable key columns at the start of `input`,
/// honoring each column's [`KeySpec`] (including bitwise-inverted `DESC`
/// columns). If `specs` is shorter than `num_cols`, remaining columns default
/// to `KeySpec::asc()`.
pub fn encoded_key_prefix_len_with_specs(
    input: &[u8],
    num_cols: usize,
    specs: &[KeySpec],
) -> Result<usize, KeyError> {
    let mut pos = 0usize;
    for i in 0..num_cols {
        if pos >= input.len() {
            return Err(KeyError::Truncated);
        }
        let spec = specs.get(i).copied().unwrap_or_default();
        let xor = if spec.desc { 0xFF } else { 0x00 };
        let tag = input[pos] ^ xor;
        pos += 1;
        match tag {
            TAG_NULL => {}
            TAG_NUM => {
                if pos >= input.len() {
                    return Err(KeyError::Truncated);
                }
                let sub = input[pos] ^ xor;
                pos += 1;
                match sub {
                    NUM_NEG_INF | NUM_ZERO | NUM_POS_INF => {}
                    NUM_NEG_FINITE | NUM_POS_FINITE => {
                        if pos + 10 > input.len() {
                            return Err(KeyError::Truncated);
                        }
                        pos += 10;
                    }
                    other => return Err(KeyError::InvalidNumeric(other)),
                }
            }
            TAG_TEXT | TAG_BLOB => {
                let _ = decode_escaped_bytes(input, &mut pos, spec.desc)?;
            }
            other => return Err(KeyError::InvalidTag(other)),
        }
    }
    Ok(pos)
}

/// Return the exact byte length consumed by `num_cols` ascending memcomparable
/// key columns at the start of `input`.
pub fn encoded_key_prefix_len(input: &[u8], num_cols: usize) -> Result<usize, KeyError> {
    encoded_key_prefix_len_with_specs(input, num_cols, &[])
}

/// 8-byte big-endian `XXH3-64` hash prefix for `HASH`-sharded groups.
#[inline]
pub fn xxh3_64_be(data: &[u8]) -> [u8; 8] {
    xxh3_64(data).to_be_bytes()
}

/// Encode a unified physical key: `prefix || table_or_idx_id(u16 BE) || suffix`.
pub fn encode_row_key_into(out: &mut Vec<u8>, prefix: &[u8], table_or_idx_id: u16, suffix: &[u8]) {
    out.extend_from_slice(prefix);
    out.extend_from_slice(&table_or_idx_id.to_be_bytes());
    out.extend_from_slice(suffix);
}

/// Encode a unified physical key into a new `Vec<u8>`.
pub fn encode_row_key(prefix: &[u8], table_or_idx_id: u16, suffix: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(prefix.len() + 2 + suffix.len());
    encode_row_key_into(&mut out, prefix, table_or_idx_id, suffix);
    out
}

/// Encode a typed `INTEGER` (`i64`) into a compact 1..=9 byte order-preserving
/// varint. Exact lexicographic byte order matches `i64::cmp` across
/// `i64::MIN..=i64::MAX`.
///
/// Tag layout:
/// - `0x38..=0x3F`: negative values `< -64` (`len = 0x40 - tag` trailing bytes)
/// - `0x40..=0x7F`: `-64..=-1` (1 byte: `(0x80 + v) as u8`)
/// - `0x80..=0xBF`: `0..=63` (1 byte: `(0x80 + v) as u8`)
/// - `0xC0..=0xC7`: positive values `>= 64` (`len = (tag - 0xC0) + 1` trailing bytes)
pub fn encode_i64_compact(out: &mut Vec<u8>, v: i64) {
    if (-64..=63).contains(&v) {
        out.push((0x80i64 + v) as u8);
    } else if v >= 64 {
        let u = v as u64;
        let len = (64 - u.leading_zeros()).div_ceil(8) as usize;
        let be = u.to_be_bytes();
        out.push(0xC0 + (len as u8 - 1));
        out.extend_from_slice(&be[8 - len..]);
    } else {
        // v < -64: !v is >= 64 and fits in 1..=8 bytes (for i64::MIN, !v == i64::MAX).
        let mag = (!v) as u64;
        let len = (64 - mag.leading_zeros()).div_ceil(8) as usize;
        let be = (!mag).to_be_bytes();
        out.push(0x40 - len as u8);
        out.extend_from_slice(&be[8 - len..]);
    }
}

/// Decode a compact order-preserving `i64` encoded by [`encode_i64_compact`],
/// returning `(value, bytes_consumed)`.
pub fn decode_i64_compact(input: &[u8]) -> Result<(i64, usize), KeyError> {
    let &tag = input.first().ok_or(KeyError::Truncated)?;
    match tag {
        0x38..=0x3F => {
            let len = (0x40 - tag) as usize;
            if 1 + len > input.len() {
                return Err(KeyError::Truncated);
            }
            let mut buf = [0xFFu8; 8];
            buf[8 - len..].copy_from_slice(&input[1..1 + len]);
            let v = i64::from_be_bytes(buf);
            if v >= -64 {
                return Err(KeyError::InvalidEncoding(
                    "non-canonical negative compact i64 in inline range",
                ));
            }
            let mag = (!v) as u64;
            let expected_len = (64 - mag.leading_zeros()).div_ceil(8) as usize;
            if len != expected_len {
                return Err(KeyError::InvalidEncoding(
                    "overlong negative compact i64 encoding",
                ));
            }
            Ok((v, 1 + len))
        }
        0x40..=0xBF => Ok(((tag as i64) - 0x80, 1)),
        0xC0..=0xC7 => {
            let len = (tag - 0xC0) as usize + 1;
            if 1 + len > input.len() {
                return Err(KeyError::Truncated);
            }
            let mut buf = [0u8; 8];
            buf[8 - len..].copy_from_slice(&input[1..1 + len]);
            let u = u64::from_be_bytes(buf);
            if u > i64::MAX as u64 {
                return Err(KeyError::InvalidNumeric(tag));
            }
            if u < 64 {
                return Err(KeyError::InvalidEncoding(
                    "non-canonical positive compact i64 in inline range",
                ));
            }
            let expected_len = (64 - u.leading_zeros()).div_ceil(8) as usize;
            if len != expected_len {
                return Err(KeyError::InvalidEncoding(
                    "overlong positive compact i64 encoding",
                ));
            }
            Ok((u as i64, 1 + len))
        }
        other => Err(KeyError::InvalidTag(other)),
    }
}

/// Encode a typed `BOOLEAN` as a single order-preserving byte (`false` = `0x00`,
/// `true` = `0x01`).
#[inline]
pub fn encode_bool(out: &mut Vec<u8>, v: bool) {
    out.push(u8::from(v));
}

/// Decode a typed `BOOLEAN` encoded by [`encode_bool`], returning
/// `(value, bytes_consumed)`.
#[inline]
pub fn decode_bool(input: &[u8]) -> Result<(bool, usize), KeyError> {
    let &b = input.first().ok_or(KeyError::Truncated)?;
    match b {
        0x00 => Ok((false, 1)),
        0x01 => Ok((true, 1)),
        other => Err(KeyError::InvalidTag(other)),
    }
}
