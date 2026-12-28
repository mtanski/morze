//! Deterministic and salted chunk ID helpers for `mdnode`.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::cluster::now_ms;

/// Reserved chunk ID base tag for persisted `TempPinTable` (`MTP2`).
pub const TEMP_PINS_CHUNK_ID: u128 = 0x4000_0000_0000_0000_0000_0000_0000_0001;

static BG_SALT_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Allocate a salted base chunk ID for background SST (`0x2`) or manifest (`0x3`)
/// writes.
///
/// Bit layout:
/// - `[127:124]`: `type_nibble`
/// - `[123:112]`: 12-bit `node_id` prefix (`node_id & 0x0FFF`; distinct nodes in a
///   cluster should use IDs in `1..=4095` to avoid prefix aliasing)
/// - `[111:104]`: reserved background lane tag `0xFE` (`254`; lane tags `254..=255`
///   are reserved, so `MdnodeConfig::validate` enforces `lanes <= 253`)
/// - `[103:64]`: 40-bit mixed time/pid/counter salt
/// - `[63:0]`: monotonic per-worker sequence starting at `1`
pub(crate) fn next_bg_chunk_base(type_nibble: u128, node_id: u64) -> u128 {
    let seq = BG_SALT_COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id() as u64;
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or_else(|_| now_ms().saturating_mul(1_000_000));
    let mixed = (nanos.wrapping_mul(0xbf58_476d_1ce4_e5b9)
        ^ pid.wrapping_mul(0x9e37_79b9_7f4a_7c15)
        ^ seq.wrapping_mul(0x94d0_49bb_1331_11eb))
        & 0x0000_00FF_FFFF_FFFF;
    let node_bits = ((node_id & 0x0FFF) as u128) << 112;
    let bg_tag_bits = 0xFEu128 << 104;
    (type_nibble << 124) | node_bits | bg_tag_bits | ((mixed as u128) << 64) | 1
}

/// Compute a deterministic, tenant- and node-namespaced chunk ID for the
/// persisted `TempPinTable` (`MTP2`) so multiple `mdnode`s never collide.
pub fn temp_pins_chunk_id(tenant_id: &str, node_id: u64) -> u128 {
    // FNV-1a 64-bit hash over tenant_id bytes.
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in tenant_id.as_bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    0x4000_0000_0000_0000_0000_0000_0000_0000u128
        | (((h & 0x00FF_FFFF_FFFF_FFFF) as u128) << 64)
        | (node_id as u128)
}
