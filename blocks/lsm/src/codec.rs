//! Shared bounded allocation and length-prefix codec helpers.

/// Allocate a `Vec<T>` with capacity bounded by `max_cap` using fallible reservation.
///
/// Rejects untrusted lengths exceeding `max_cap` before touching the allocator,
/// and surfaces allocation failure as an error instead of aborting.
#[inline]
pub fn try_with_cap_capped<T>(requested: usize, max_cap: usize) -> Result<Vec<T>, &'static str> {
    if requested > max_cap {
        return Err("requested capacity exceeds cap");
    }
    let mut vec = Vec::new();
    vec.try_reserve(requested)
        .map_err(|_| "allocation failed")?;
    Ok(vec)
}

/// Append a little-endian `u32` length prefix to `out`, enforcing `len <= max_len`.
#[inline]
pub fn push_u32_len(out: &mut Vec<u8>, len: usize, max_len: usize) -> Result<(), &'static str> {
    if len > max_len {
        return Err("length exceeds cap");
    }
    let n = u32::try_from(len).map_err(|_| "length overflows u32")?;
    out.extend_from_slice(&n.to_le_bytes());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn try_with_cap_capped_enforces_bound() {
        let ok: Vec<u8> = try_with_cap_capped(16, 32).unwrap();
        assert!(ok.capacity() >= 16);
        assert!(try_with_cap_capped::<u8>(33, 32).is_err());
        assert!(try_with_cap_capped::<u8>(usize::MAX, usize::MAX).is_err());
    }

    #[test]
    fn push_u32_len_encodes_and_rejects_overflow() {
        let mut buf = Vec::new();
        push_u32_len(&mut buf, 0, 10).unwrap();
        push_u32_len(&mut buf, 10, 10).unwrap();
        assert_eq!(&buf[0..4], &0u32.to_le_bytes());
        assert_eq!(&buf[4..8], &10u32.to_le_bytes());
        assert!(push_u32_len(&mut buf, 11, 10).is_err());
    }
}
