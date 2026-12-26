//! Pure-Rust helper functions for `morzedb`.

/// Compute the smallest byte string strictly greater than every key sharing
/// `bytes` as a prefix. Returns `None` if `bytes` is empty or consists solely
/// of `0xFF`.
#[inline]
pub fn morze_next_prefix(bytes: &[u8]) -> Option<Vec<u8>> {
    morze_lsm::next_prefix(bytes)
}
