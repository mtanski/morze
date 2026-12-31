//! Bounds-checked little-endian wire decoders for `snode` RPC handlers.

#[inline]
pub(crate) fn read_u32_le(buf: &[u8], off: usize) -> Option<u32> {
    let bytes: [u8; 4] = buf.get(off..off.checked_add(4)?)?.try_into().ok()?;
    Some(u32::from_le_bytes(bytes))
}

#[inline]
pub(crate) fn read_u64_le(buf: &[u8], off: usize) -> Option<u64> {
    let bytes: [u8; 8] = buf.get(off..off.checked_add(8)?)?.try_into().ok()?;
    Some(u64::from_le_bytes(bytes))
}

#[inline]
pub(crate) fn read_u128_le(buf: &[u8], off: usize) -> Option<u128> {
    let bytes: [u8; 16] = buf.get(off..off.checked_add(16)?)?.try_into().ok()?;
    Some(u128::from_le_bytes(bytes))
}

#[inline]
pub(crate) fn read_arr16(buf: &[u8], off: usize) -> Option<[u8; 16]> {
    buf.get(off..off.checked_add(16)?)?.try_into().ok()
}
