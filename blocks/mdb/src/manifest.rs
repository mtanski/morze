//! Dual 4 KiB A/B Manifest encoding and decoding (`MZMD`).

use crate::{EMPTY_PAGE, FORMAT_VERSION, PAGE_SIZE};

/// Magic header for Manifest pages.
pub const MANIFEST_MAGIC: &[u8; 4] = b"MZMD";

/// Byte offset of Manifest A within a shard region.
pub const MANIFEST_A_OFFSET: u64 = 0;

/// Byte offset of Manifest B within a shard region.
pub const MANIFEST_B_OFFSET: u64 = PAGE_SIZE as u64;

/// Which of the dual manifest slots is active or targeted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManifestSlot {
    A,
    B,
}

impl ManifestSlot {
    /// Returns the other manifest slot.
    pub const fn other(self) -> Self {
        match self {
            Self::A => Self::B,
            Self::B => Self::A,
        }
    }

    /// Byte offset of this slot within the shard region.
    pub const fn offset(self) -> u64 {
        match self {
            Self::A => MANIFEST_A_OFFSET,
            Self::B => MANIFEST_B_OFFSET,
        }
    }
}

/// On-disk shard metadata manifest.
///
/// Layout (little-endian, padded to `PAGE_SIZE` = 4096 bytes):
/// - `[0..4]`   magic `b"MZMD"`
/// - `[4..8]`   version (`u32`, = 1)
/// - `[8..16]`  `manifest_gen` (`u64`)
/// - `[16..20]` `root_page` (`u32`, `u32::MAX` = empty)
/// - `[20..24]` reserved (`u32`, = 0)
/// - `[24..32]` `wal_checkpoint_seq` (`u64`)
/// - `[32..36]` `wal_tail_off` (`u32`)
/// - `[36..40]` `free_list_head` (`u32`)
/// - `[40..44]` `crc32` (`u32`, CRC32 over `[0..40]`)
/// - `[44..4096]` zero padding
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Manifest {
    pub manifest_gen: u64,
    pub root_page: u32,
    pub wal_checkpoint_seq: u64,
    pub wal_tail_off: u32,
    pub free_list_head: u32,
}

impl Default for Manifest {
    fn default() -> Self {
        Self {
            manifest_gen: 0,
            root_page: EMPTY_PAGE,
            wal_checkpoint_seq: 0,
            wal_tail_off: 0,
            free_list_head: EMPTY_PAGE,
        }
    }
}

impl Manifest {
    /// Encodes this manifest into a 4 KiB buffer with CRC32.
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = vec![0u8; PAGE_SIZE];
        buf[0..4].copy_from_slice(MANIFEST_MAGIC);
        buf[4..8].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
        buf[8..16].copy_from_slice(&self.manifest_gen.to_le_bytes());
        buf[16..20].copy_from_slice(&self.root_page.to_le_bytes());
        buf[20..24].copy_from_slice(&0u32.to_le_bytes());
        buf[24..32].copy_from_slice(&self.wal_checkpoint_seq.to_le_bytes());
        buf[32..36].copy_from_slice(&self.wal_tail_off.to_le_bytes());
        buf[36..40].copy_from_slice(&self.free_list_head.to_le_bytes());

        let crc = crc32fast::hash(&buf[0..40]);
        buf[40..44].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    /// Decodes and validates a 4 KiB manifest buffer.
    pub fn decode(buf: &[u8]) -> Option<Self> {
        if buf.len() < PAGE_SIZE {
            return None;
        }
        if &buf[0..4] != MANIFEST_MAGIC {
            return None;
        }
        let version = u32::from_le_bytes(buf[4..8].try_into().ok()?);
        if version != FORMAT_VERSION {
            return None;
        }
        let stored_crc = u32::from_le_bytes(buf[40..44].try_into().ok()?);
        let computed_crc = crc32fast::hash(&buf[0..40]);
        if stored_crc != computed_crc {
            return None;
        }

        let manifest_gen = u64::from_le_bytes(buf[8..16].try_into().ok()?);
        let root_page = u32::from_le_bytes(buf[16..20].try_into().ok()?);
        let wal_checkpoint_seq = u64::from_le_bytes(buf[24..32].try_into().ok()?);
        let wal_tail_off = u32::from_le_bytes(buf[32..36].try_into().ok()?);
        let free_list_head = u32::from_le_bytes(buf[36..40].try_into().ok()?);

        Some(Self {
            manifest_gen,
            root_page,
            wal_checkpoint_seq,
            wal_tail_off,
            free_list_head,
        })
    }

    /// Chooses the valid A/B manifest with the highest `manifest_gen`.
    /// On equal generations, prefers slot A deterministically.
    pub fn pick_latest(manifest_a: &[u8], manifest_b: &[u8]) -> Option<(Self, ManifestSlot)> {
        match (Self::decode(manifest_a), Self::decode(manifest_b)) {
            (Some(a), Some(b)) => {
                if b.manifest_gen > a.manifest_gen {
                    Some((b, ManifestSlot::B))
                } else {
                    Some((a, ManifestSlot::A))
                }
            }
            (Some(a), None) => Some((a, ManifestSlot::A)),
            (None, Some(b)) => Some((b, ManifestSlot::B)),
            (None, None) => None,
        }
    }
}
