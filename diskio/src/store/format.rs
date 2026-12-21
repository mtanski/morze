//! On-disk wire format constants and `zerocopy` structs for SegmentStore (SB v6).
//!
//! SB v6 stores all chunk/segment metadata inside a dedicated `redb 5` region
//! (`[meta_offset .. meta_offset + meta_len)`). Data segments hold pure
//! 4 KiB-aligned payload extents with no inline commit headers or entries.

use std::io;

use zerocopy::little_endian::{U32, U64};
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

use super::invalid;

pub(super) const SB_MAGIC: u32 = 0x4D5A_5342; // MZSB
pub(super) const SB_VERSION: u32 = 6; // v6: redb 5 MetaStore + pure 4 KiB-aligned data extents
pub(super) const SB_FLAG_DIRECT: u32 = 1;
pub(super) const SB_BLOCK: u64 = 4096;
pub(super) const ALIGN: u64 = 4096;

pub(super) const MIN_META_LEN: u64 = 512 * 1024;
pub(super) const MAX_META_LEN: u64 = 512 * 1024 * 1024;
pub(super) const TINY_IMAGE_THRESHOLD: u64 = 8 * 1024 * 1024;
pub(super) const TINY_MIN_META_LEN: u64 = 512 * 1024;
pub(super) const TINY_MAX_META_LEN: u64 = 512 * 1024;
/// Conservative per-chunk metadata budget in bytes (measured 178-195 B/chunk
/// in `redb 5` including COW/B-tree overhead).
pub(super) const META_BYTES_PER_CHUNK_BUDGET: u64 = 256;
/// Minimum headroom reserved in the metadata region for final sync/delete/seal
/// commits before new chunk inserts are refused.
pub(super) const META_HEADROOM_MIN: u64 = 64 * 1024;

// Entry flags stored in `ChunkMeta::flags` / `IndexEntry::flags`.
// `ENTRY_FLAG_SCRUB_BAD` matches `crate::meta::CHUNK_FLAG_SCRUB_BAD`.
pub(super) const ENTRY_FLAG_SCRUB_BAD: u16 = crate::meta::CHUNK_FLAG_SCRUB_BAD;
pub(super) const ENTRY_FLAG_PUT: u16 = 1 << 1;
pub(super) const ENTRY_FLAG_SMALL_PACKED: u16 = 1 << 2;

// ---------------------------------------------------------------------------
// Wire struct (exact little-endian byte layout, verified by size assert).
// ---------------------------------------------------------------------------

/// Superblock v6 (`MZSB`), 96 bytes at the start of a 4 KiB block.
/// Stored at slot A (offset 0) and backup slot B (offset 4096).
#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned, Clone, Copy, Debug, Default)]
#[repr(C)]
pub(super) struct SuperblockV6 {
    pub magic: U32,
    pub version: U32,
    pub segment_size: U64,
    pub segment_count: U64,
    pub meta_offset: U64,
    pub meta_len: U64,
    pub data_offset: U64,
    pub flags: U32,
    pub cluster_uuid: [u8; 16],
    pub device_uuid: [u8; 16],
    pub owner_epoch: U64,
    pub crc: U32,
}

const _: () = assert!(core::mem::size_of::<SuperblockV6>() == 96);

// ---------------------------------------------------------------------------
// Checksum helper.
// ---------------------------------------------------------------------------

/// Standard IEEE CRC-32 via `crc32fast` (runtime-dispatched SIMD:
/// PCLMULQDQ on x86_64, PMULL/CRC32 on aarch64, slice-by-8 fallback).
pub(super) fn crc32(data: &[u8]) -> u32 {
    crc32fast::hash(data)
}

// ---------------------------------------------------------------------------
// In-memory geometry descriptor + encode/decode helpers.
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
pub(super) struct Layout {
    pub segment_size: u64,
    pub segment_count: u64,
    pub meta_offset: u64,
    pub meta_len: u64,
    pub data_offset: u64,
    pub flags: u32,
    pub cluster_uuid: [u8; 16],
    pub device_uuid: [u8; 16],
    pub owner_epoch: u64,
}

/// Compute `meta_len` for an image of `total` bytes.
///
/// Uses `((total / 32) & !(ALIGN - 1)).clamp(512 KiB, 512 MiB)` for normal
/// images, and pins tiny unit-test images under 8 MiB to `512 KiB` so
/// small-image tests still fit cleanly.
pub(super) fn compute_meta_len(total: u64) -> u64 {
    let raw = (total / 32) & !(ALIGN - 1);
    if total < TINY_IMAGE_THRESHOLD {
        raw.clamp(TINY_MIN_META_LEN, TINY_MAX_META_LEN)
    } else {
        raw.clamp(MIN_META_LEN, MAX_META_LEN)
    }
}

/// Conservative maximum number of live chunks guaranteed to fit in a metadata
/// region of `meta_len` bytes before refusing new inserts.
pub(super) fn max_chunks_for_meta_len(meta_len: u64) -> u64 {
    let headroom = (meta_len / 16).max(META_HEADROOM_MIN);
    meta_len.saturating_sub(headroom) / META_BYTES_PER_CHUNK_BUDGET
}

pub(super) fn encode_superblock(layout: &Layout) -> [u8; SB_BLOCK as usize] {
    let mut sb = [0u8; SB_BLOCK as usize];
    let wire = SuperblockV6 {
        magic: U32::new(SB_MAGIC),
        version: U32::new(SB_VERSION),
        segment_size: U64::new(layout.segment_size),
        segment_count: U64::new(layout.segment_count),
        meta_offset: U64::new(layout.meta_offset),
        meta_len: U64::new(layout.meta_len),
        data_offset: U64::new(layout.data_offset),
        flags: U32::new(layout.flags),
        cluster_uuid: layout.cluster_uuid,
        device_uuid: layout.device_uuid,
        owner_epoch: U64::new(layout.owner_epoch),
        crc: U32::new(0),
    };
    let n = core::mem::size_of::<SuperblockV6>();
    sb[..n].copy_from_slice(wire.as_bytes());
    let crc = crc32(&sb[..n - 4]);
    let w = SuperblockV6::mut_from_bytes(&mut sb[..n]).expect("size matches");
    w.crc = U32::new(crc);
    sb
}

pub(super) fn parse_superblock(sb: &[u8]) -> io::Result<Layout> {
    if sb.len() < SB_BLOCK as usize {
        return Err(invalid("bad superblock magic"));
    }
    let n = core::mem::size_of::<SuperblockV6>();
    let w = SuperblockV6::ref_from_prefix(sb)
        .map_err(|_| invalid("bad superblock magic"))?
        .0;
    if w.magic.get() != SB_MAGIC {
        return Err(invalid("bad superblock magic"));
    }
    if w.version.get() != SB_VERSION {
        return Err(invalid("unsupported superblock version"));
    }
    if crc32(&sb[..n - 4]) != w.crc.get() {
        return Err(invalid("superblock checksum mismatch"));
    }
    let meta_offset = w.meta_offset.get();
    let meta_len = w.meta_len.get();
    let data_offset = w.data_offset.get();
    if meta_offset < 2 * SB_BLOCK
        || meta_len == 0
        || !meta_offset.is_multiple_of(ALIGN)
        || !meta_len.is_multiple_of(ALIGN)
        || meta_offset.saturating_add(meta_len) > data_offset
    {
        return Err(invalid("invalid superblock metadata region"));
    }
    Ok(Layout {
        segment_size: w.segment_size.get(),
        segment_count: w.segment_count.get(),
        meta_offset,
        meta_len,
        data_offset,
        flags: w.flags.get(),
        cluster_uuid: w.cluster_uuid,
        device_uuid: w.device_uuid,
        owner_epoch: w.owner_epoch.get(),
    })
}
