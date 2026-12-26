//! Pure-Rust helper functions and UDFs for `morzedb`.

use std::cmp::Ordering;

use xxhash_rust::xxh3::xxh3_64;

/// Compute the smallest byte string strictly greater than every key sharing
/// `bytes` as a prefix. Returns `None` if `bytes` is empty or consists solely
/// of `0xFF`.
pub fn morze_next_prefix(bytes: &[u8]) -> Option<Vec<u8>> {
    if bytes.is_empty() {
        return None;
    }
    let mut out = bytes.to_vec();
    while let Some(last) = out.last_mut() {
        if *last < 0xFF {
            *last += 1;
            return Some(out);
        }
        out.pop();
    }
    None
}

/// Compare two 16-byte big-endian unsigned 128-bit integers.
/// Returns `-1`, `0`, or `1`. Non-16-byte slices fall back to lexicographical
/// byte order.
pub fn morze_u128_cmp_be(a: &[u8], b: &[u8]) -> i64 {
    let ord = match (a.try_into(), b.try_into()) {
        (Ok(ab), Ok(bb)) => u128::from_be_bytes(ab).cmp(&u128::from_be_bytes(bb)),
        _ => a.cmp(b),
    };
    ordering_to_i64(ord)
}

/// Compare two 16-byte little-endian unsigned 128-bit integers.
/// Returns `-1`, `0`, or `1`. Non-16-byte slices fall back to lexicographical
/// byte order.
pub fn morze_u128_cmp_le(a: &[u8], b: &[u8]) -> i64 {
    let ord = match (a.try_into(), b.try_into()) {
        (Ok(ab), Ok(bb)) => u128::from_le_bytes(ab).cmp(&u128::from_le_bytes(bb)),
        _ => a.cmp(b),
    };
    ordering_to_i64(ord)
}

/// Compare two 16-byte unsigned 128-bit integers in native `morze`
/// little-endian wire format. Returns `-1`, `0`, or `1`.
pub fn morze_u128_cmp(a: &[u8], b: &[u8]) -> i64 {
    morze_u128_cmp_le(a, b)
}

/// Deterministic 64-bit XXH3 hash helper.
pub fn morze_xxh3(bytes: &[u8]) -> u64 {
    xxh3_64(bytes)
}

#[inline]
fn ordering_to_i64(ord: Ordering) -> i64 {
    match ord {
        Ordering::Less => -1,
        Ordering::Equal => 0,
        Ordering::Greater => 1,
    }
}
