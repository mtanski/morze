//! Persistent sharded fixed-unit extent store (`Phase 2`).
//!
//! Splits a single device/file into:
//! - A/B CRC32-protected `ExtentSuperblock`s at offsets `0` and `4096` (`MZEX`)
//! - `M` independent `morze-mdb` shard regions (`[meta_offset + s * shard_meta_len .. + shard_meta_len)`)
//! - A shared pool of `unit_count` fixed-size `alloc_unit_bytes` data units starting at `data_offset`
//!
//! Runtime lane assignment (`open_lanes(path, K)` where `K` divides `M`) assigns
//! shards `{ s in 0..M | s % K == L }` exclusively to lane `L`, each with its
//! own `BlockDevice` fd and lock-free `LaneUnitCache`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::os::unix::io::AsRawFd;
use std::path::Path;
use std::sync::Arc;

use morze_mdb::manifest::{Manifest, MANIFEST_A_OFFSET, MANIFEST_B_OFFSET};
use morze_mdb::page::{NodeKind, Page};
use morze_mdb::wal::{scan_wal, WalOp};
use morze_mdb::{Mdb, ShardLayout, EMPTY_PAGE, PAGE_SIZE as MDB_PAGE_SIZE};

use crate::device::{AlignedBuf, BlockDevice, DevCompletion, FlushPolicy, ALIGN};
use crate::extent_alloc::{Extent, ExtentList, LaneZoneAllocator};
use crate::unit_manager::{DeviceClass, LaneUnitCache, UnitId};
use crate::FxHashMap;

mod ops;
mod recovery;
#[cfg(test)]
mod tests;

pub use recovery::{fsck_extent_store, open_lanes, ExtentFsckReport};

/// 128-bit chunk identifier.
pub type ChunkId = u128;

/// Per-chunk extent metadata stored in each shard's `morze-mdb` CoW B+tree.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ChunkExtentMeta {
    pub len: u64,
    pub sealed: bool,
    pub crc: u32,
    pub extents: Vec<UnitId>,
    /// Variable 4 KiB-aligned extents (empty for legacy v1 fixed-unit entries).
    pub block_extents: ExtentList,
}

pub const EXTENT_SB_MAGIC: [u8; 4] = *b"MZEX";
pub const EXTENT_SB_VERSION: u32 = 1;
pub const EXTENT_SB_A_OFFSET: u64 = 0;
pub const EXTENT_SB_B_OFFSET: u64 = 4096;
pub const EXTENT_META_OFFSET: u64 = 8192;
pub const EXTENT_SB_BLOCK_SIZE: usize = 4096;
const EXTENT_SB_ENCODED_LEN: usize = 51;

/// Per-shard metadata headroom threshold (90%).
const META_HEADROOM_NUM: u64 = 9;
const META_HEADROOM_DEN: u64 = 10;

/// Maximum number of open-chunk partial tail blocks cached per lane.
/// At ~4 KiB per entry, 4,096 entries bounds per-lane tail cache RAM at ~16 MiB.
const TAIL_CACHE_CAP: usize = 4096;

/// Compute the 4 KiB-aligned WAL ring length for a shard region.
fn shard_wal_len(shard_meta_len: u64) -> u64 {
    let ps = MDB_PAGE_SIZE as u64;
    let quarter = (shard_meta_len / 4 / ps) * ps;
    quarter.clamp(4 * ps, 4 * 1024 * 1024)
}

fn shard_layout(shard_meta_len: u64) -> io::Result<ShardLayout> {
    ShardLayout::from_region(shard_meta_len, shard_wal_len(shard_meta_len))
}

#[inline]
fn encode_chunk_key(pool_id: u32, chunk_id: ChunkId) -> [u8; 20] {
    let mut k = [0u8; 20];
    k[0..4].copy_from_slice(&pool_id.to_be_bytes());
    k[4..20].copy_from_slice(&chunk_id.to_be_bytes());
    k
}

#[inline]
fn decode_chunk_key(key: &[u8]) -> io::Result<(u32, ChunkId)> {
    if key.len() != 20 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid mdb chunk key length: {}", key.len()),
        ));
    }
    let pool_id = u32::from_be_bytes(key[0..4].try_into().unwrap());
    let chunk_id = u128::from_be_bytes(key[4..20].try_into().unwrap());
    Ok((pool_id, chunk_id))
}

/// Group-commit cap for `FlushPolicy::Durable { .. }` awaiting-sync ops.
const DURABLE_BATCH_CAP: usize = 512;
/// Delayed-policy coalesced sync byte threshold.
const SYNC_BYTES: u64 = 256 * 1024 * 1024;
/// High bit marking synthetic op tokens (e.g., durable metadata-only seal
/// or coalesced staging writes) so they never collide with `BlockDevice` tokens.
const SYNTHETIC_TOKEN_BIT: u64 = 1u64 << 63;
/// Default per-lane coalesced staging write buffer size (2 MiB).
pub const DEFAULT_STAGING_BUF_BYTES: usize = 2 * 1024 * 1024;
/// Writes up to this size use `ZoneKind::Packed` sequential packing.
const PACKED_THRESHOLD_BYTES: usize = 128 * 1024;

struct StagingOp {
    token: u64,
    new_len: u64,
    meta_update: Option<PendingMetaUpdate>,
}

struct StagingBatch {
    dev_off: u64,
    len: usize,
    buf: AlignedBuf,
    ops: Vec<StagingOp>,
}

/// Cached 4 KiB partial tail block for an open chunk so sub-4 KiB appends
/// never issue a synchronous `pread` RMW.
struct TailBlock {
    aligned_dev_off: u64,
    valid_len: usize,
    data: [u8; ALIGN as usize],
    slot: usize,
    referenced: bool,
}

/// Result of submitting an async extent operation.
#[derive(Debug)]
pub enum ExtentSubmit {
    /// Completed immediately with no device I/O required.
    Done(io::Result<u64>),
    /// Wait for the matching `ExtentCompletion` with this token from
    /// `poll_op_completions_into`.
    Pending(u64),
}

/// Completed async extent operation returned by `poll_op_completions_into`.
pub enum ExtentCompletion {
    Read {
        token: u64,
        result: io::Result<bytes::Bytes>,
    },
    Write {
        token: u64,
        result: io::Result<u64>,
    },
}

#[derive(Default)]
struct RetiredExtents {
    legacy_units: Vec<UnitId>,
    block_extents: Vec<ExtentList>,
}

impl RetiredExtents {
    fn is_empty(&self) -> bool {
        self.legacy_units.is_empty() && self.block_extents.is_empty()
    }

    fn push_legacy(&mut self, units: Vec<UnitId>) {
        if !units.is_empty() {
            self.legacy_units.extend(units);
        }
    }

    fn push_blocks(&mut self, blocks: ExtentList) {
        if !blocks.is_empty() {
            self.block_extents.push(blocks);
        }
    }

    fn extend(&mut self, other: RetiredExtents) {
        self.legacy_units.extend(other.legacy_units);
        self.block_extents.extend(other.block_extents);
    }
}

#[derive(Clone)]
struct PendingWalWrite {
    shard: u16,
    seq: u64,
    dev_off: u64,
    buf: Arc<AlignedBuf>,
    len: usize,
}

struct PendingMetaUpdate {
    shard: u16,
    pool_id: u32,
    chunk_id: ChunkId,
    meta: ChunkExtentMeta,
    prev_meta: Option<ChunkExtentMeta>,
    old_legacy: Vec<UnitId>,
    old_blocks: ExtentList,
}

struct PendingWrite {
    new_len: u64,
    aligned_bytes: u64,
    remaining_sqes: usize,
    first_err: Option<io::Error>,
    /// Newly allocated variable block extents owned by this write; freed on
    /// CQE drain if `first_err.is_some()`.
    owned_blocks: ExtentList,
    /// Newly allocated legacy units owned by this write; released on CQE drain
    /// if `first_err.is_some()`.
    owned_units: Vec<UnitId>,
    /// Deferred metadata WAL update applied only after all SQEs succeed.
    meta_update: Option<PendingMetaUpdate>,
    /// Whether this write originated from `flush_staging()`, in which case
    /// `meta_update.meta.block_extents` on `first` and `extra_ops` are owned
    /// exclusively by this write and must be freed on CQE error rollback.
    is_staging: bool,
    /// Additional ops coalesced into the same sequential staging SQE.
    extra_ops: Vec<StagingOp>,
}

struct AwaitingSyncOp {
    token: u64,
    new_len: u64,
}

enum MetaIoKind {
    WalWrite {
        batch_id: u64,
        retry: Option<PendingWalWrite>,
    },
    PreWalDataSync {
        covered_ops: Vec<AwaitingSyncOp>,
        covered_bytes: u64,
        covered_retired: RetiredExtents,
    },
    PostWalSync {
        covered_ops: Vec<AwaitingSyncOp>,
        covered_bytes: u64,
        covered_retired: RetiredExtents,
        shard_seqs: Vec<(u16, u64)>,
        has_deferred_wal: bool,
    },
    DelayedDataSync {
        covered_bytes: u64,
    },
    CowPageWrite,
    CowPageSync {
        shard: u16,
    },
    CowManifestWrite {
        shard: u16,
    },
    CowManifestSync {
        shard: u16,
        new_checkpoint_seq: u64,
    },
}

struct WalBatchInflight {
    batch_id: u64,
    remaining_writes: usize,
    covered_ops: Vec<AwaitingSyncOp>,
    covered_bytes: u64,
    covered_retired: RetiredExtents,
    shard_seqs: Vec<(u16, u64)>,
    need_post_sync: bool,
    used_dsync: bool,
    has_deferred_wal: bool,
    failed_dsync_writes: Vec<PendingWalWrite>,
    first_err: Option<io::Error>,
}

struct CowInflight {
    shard: u16,
    manifest_write: (u64, Vec<u8>),
    new_checkpoint_seq: u64,
    remaining_page_writes: usize,
    first_err: Option<io::Error>,
}

fn clone_io_error(e: &io::Error) -> io::Error {
    match e.raw_os_error() {
        Some(code) => io::Error::from_raw_os_error(code),
        None => io::Error::new(e.kind(), e.to_string()),
    }
}

/// Default shard count `M` for a given `DeviceClass`.
pub fn default_shard_count(class: DeviceClass) -> u16 {
    match class {
        DeviceClass::Nvme => 8,
        DeviceClass::Zns => 4,
        DeviceClass::CmrHdd | DeviceClass::HmSmr => 1,
    }
}

fn device_class_to_u8(class: DeviceClass) -> u8 {
    match class {
        DeviceClass::Nvme => 0,
        DeviceClass::Zns => 1,
        DeviceClass::CmrHdd => 2,
        DeviceClass::HmSmr => 3,
    }
}

fn device_class_from_u8(v: u8) -> io::Result<DeviceClass> {
    match v {
        0 => Ok(DeviceClass::Nvme),
        1 => Ok(DeviceClass::Zns),
        2 => Ok(DeviceClass::CmrHdd),
        3 => Ok(DeviceClass::HmSmr),
        other => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unknown device_class: {other}"),
        )),
    }
}

/// On-disk A/B superblock (`MZEX`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExtentSuperblock {
    pub magic: [u8; 4],
    pub version: u32,
    pub device_class: u8,
    pub shard_count: u16,
    pub alloc_unit_bytes: u64,
    pub unit_count: u32,
    pub meta_offset: u64,
    pub shard_meta_len: u64,
    pub data_offset: u64,
    pub crc: u32,
}

impl ExtentSuperblock {
    pub fn new(
        device_class: DeviceClass,
        shard_count: u16,
        alloc_unit_bytes: u64,
        unit_count: u32,
        shard_meta_len: u64,
    ) -> io::Result<Self> {
        if shard_count == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "shard_count must be > 0",
            ));
        }
        if alloc_unit_bytes == 0 || !alloc_unit_bytes.is_multiple_of(ALIGN) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("alloc_unit_bytes must be a non-zero multiple of {ALIGN}"),
            ));
        }
        if shard_meta_len < 64 * 1024 || !shard_meta_len.is_multiple_of(ALIGN) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("shard_meta_len must be >= 64 KiB and a multiple of {ALIGN}"),
            ));
        }
        let meta_end = EXTENT_META_OFFSET
            .checked_add(shard_count as u64 * shard_meta_len)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "meta region overflow"))?;
        let data_offset = meta_end.div_ceil(alloc_unit_bytes) * alloc_unit_bytes;

        let mut sb = Self {
            magic: EXTENT_SB_MAGIC,
            version: EXTENT_SB_VERSION,
            device_class: device_class_to_u8(device_class),
            shard_count,
            alloc_unit_bytes,
            unit_count,
            meta_offset: EXTENT_META_OFFSET,
            shard_meta_len,
            data_offset,
            crc: 0,
        };
        sb.crc = sb.compute_crc();
        Ok(sb)
    }

    pub fn device_class_enum(&self) -> io::Result<DeviceClass> {
        device_class_from_u8(self.device_class)
    }

    pub fn total_bytes(&self) -> u64 {
        (self.unit_count as u64)
            .checked_mul(self.alloc_unit_bytes)
            .and_then(|n| self.data_offset.checked_add(n))
            .expect("superblock total_bytes overflow")
    }

    fn encode_payload(&self, buf: &mut [u8; EXTENT_SB_ENCODED_LEN - 4]) {
        let mut p = 0;
        buf[p..p + 4].copy_from_slice(&self.magic);
        p += 4;
        buf[p..p + 4].copy_from_slice(&self.version.to_le_bytes());
        p += 4;
        buf[p] = self.device_class;
        p += 1;
        buf[p..p + 2].copy_from_slice(&self.shard_count.to_le_bytes());
        p += 2;
        buf[p..p + 8].copy_from_slice(&self.alloc_unit_bytes.to_le_bytes());
        p += 8;
        buf[p..p + 4].copy_from_slice(&self.unit_count.to_le_bytes());
        p += 4;
        buf[p..p + 8].copy_from_slice(&self.meta_offset.to_le_bytes());
        p += 8;
        buf[p..p + 8].copy_from_slice(&self.shard_meta_len.to_le_bytes());
        p += 8;
        buf[p..p + 8].copy_from_slice(&self.data_offset.to_le_bytes());
    }

    fn compute_crc(&self) -> u32 {
        let mut payload = [0u8; EXTENT_SB_ENCODED_LEN - 4];
        self.encode_payload(&mut payload);
        crc32fast::hash(&payload)
    }

    pub fn encode_block(&self) -> [u8; EXTENT_SB_BLOCK_SIZE] {
        let mut block = [0u8; EXTENT_SB_BLOCK_SIZE];
        let mut payload = [0u8; EXTENT_SB_ENCODED_LEN - 4];
        self.encode_payload(&mut payload);
        let crc = crc32fast::hash(&payload);
        block[..EXTENT_SB_ENCODED_LEN - 4].copy_from_slice(&payload);
        block[EXTENT_SB_ENCODED_LEN - 4..EXTENT_SB_ENCODED_LEN]
            .copy_from_slice(&crc.to_le_bytes());
        block
    }

    pub fn decode_block(block: &[u8; EXTENT_SB_BLOCK_SIZE]) -> io::Result<Self> {
        let payload = &block[..EXTENT_SB_ENCODED_LEN - 4];
        let stored_crc = u32::from_le_bytes(
            block[EXTENT_SB_ENCODED_LEN - 4..EXTENT_SB_ENCODED_LEN]
                .try_into()
                .unwrap(),
        );
        let computed = crc32fast::hash(payload);
        if stored_crc != computed {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("superblock CRC mismatch: stored={stored_crc:#x} computed={computed:#x}"),
            ));
        }

        let magic: [u8; 4] = payload[0..4].try_into().unwrap();
        if magic != EXTENT_SB_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("bad superblock magic: {magic:?}"),
            ));
        }
        let version = u32::from_le_bytes(payload[4..8].try_into().unwrap());
        if version != EXTENT_SB_VERSION {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unsupported superblock version: {version}"),
            ));
        }
        let device_class = payload[8];
        let _ = device_class_from_u8(device_class)?;
        let shard_count = u16::from_le_bytes(payload[9..11].try_into().unwrap());
        let alloc_unit_bytes = u64::from_le_bytes(payload[11..19].try_into().unwrap());
        let unit_count = u32::from_le_bytes(payload[19..23].try_into().unwrap());
        let meta_offset = u64::from_le_bytes(payload[23..31].try_into().unwrap());
        let shard_meta_len = u64::from_le_bytes(payload[31..39].try_into().unwrap());
        let data_offset = u64::from_le_bytes(payload[39..47].try_into().unwrap());

        if shard_count == 0 || alloc_unit_bytes == 0 || alloc_unit_bytes % ALIGN != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid superblock geometry",
            ));
        }
        if (unit_count as u64)
            .checked_mul(alloc_unit_bytes)
            .and_then(|n| data_offset.checked_add(n))
            .is_none()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "superblock total_bytes overflow",
            ));
        }

        Ok(Self {
            magic,
            version,
            device_class,
            shard_count,
            alloc_unit_bytes,
            unit_count,
            meta_offset,
            shard_meta_len,
            data_offset,
            crc: stored_crc,
        })
    }
}

fn read_superblock_at(file: &File, offset: u64) -> io::Result<ExtentSuperblock> {
    let mut block = [0u8; EXTENT_SB_BLOCK_SIZE];
    file.read_exact_at(&mut block, offset)?;
    ExtentSuperblock::decode_block(&block)
}

/// Read and validate A/B superblocks from `file`.
pub fn load_superblock(file: &File) -> io::Result<ExtentSuperblock> {
    let a = read_superblock_at(file, EXTENT_SB_A_OFFSET);
    let b = read_superblock_at(file, EXTENT_SB_B_OFFSET);
    match (a, b) {
        (Ok(sb_a), _) => Ok(sb_a),
        (Err(_), Ok(sb_b)) => Ok(sb_b),
        (Err(ea), Err(eb)) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("both superblocks invalid: A={ea}; B={eb}"),
        )),
    }
}

/// Encode `ChunkExtentMeta` into compact little-endian bytes.
///
/// Flag byte 0/1 = legacy v1 fixed-unit (`extents: Vec<UnitId>`).
/// Flag byte 2/3 = v2 variable 4 KiB extents (`block_extents: ExtentList`).
pub fn encode_extent_meta(meta: &ChunkExtentMeta) -> Vec<u8> {
    if !meta.block_extents.is_empty() {
        let slice = meta.block_extents.as_slice();
        let mut out = Vec::with_capacity(17 + slice.len() * 12);
        out.extend_from_slice(&meta.len.to_le_bytes());
        out.push(if meta.sealed { 3 } else { 2 });
        out.extend_from_slice(&meta.crc.to_le_bytes());
        out.extend_from_slice(&(slice.len() as u32).to_le_bytes());
        for ext in slice {
            out.extend_from_slice(&ext.offset_blocks.to_le_bytes());
            out.extend_from_slice(&ext.len_blocks.to_le_bytes());
        }
        return out;
    }
    let mut out = Vec::with_capacity(17 + meta.extents.len() * 4);
    out.extend_from_slice(&meta.len.to_le_bytes());
    out.push(if meta.sealed { 1 } else { 0 });
    out.extend_from_slice(&meta.crc.to_le_bytes());
    out.extend_from_slice(&(meta.extents.len() as u32).to_le_bytes());
    for &u in &meta.extents {
        out.extend_from_slice(&u.to_le_bytes());
    }
    out
}

/// Decode `ChunkExtentMeta` from compact little-endian bytes (v1 and v2).
pub fn decode_extent_meta(bytes: &[u8]) -> io::Result<ChunkExtentMeta> {
    if bytes.len() < 17 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "ChunkExtentMeta truncated",
        ));
    }
    let len = u64::from_le_bytes(bytes[0..8].try_into().unwrap());
    let flag = bytes[8];
    let crc = u32::from_le_bytes(bytes[9..13].try_into().unwrap());
    let ext_count = u32::from_le_bytes(bytes[13..17].try_into().unwrap()) as usize;
    match flag {
        0 | 1 => {
            let expected = ext_count
                .checked_mul(4)
                .and_then(|n| n.checked_add(17))
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "ChunkExtentMeta ext_count overflow",
                    )
                })?;
            if bytes.len() != expected {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "ChunkExtentMeta length mismatch: got {}, expected {expected}",
                        bytes.len()
                    ),
                ));
            }
            let mut extents = Vec::with_capacity(ext_count);
            for i in 0..ext_count {
                let off = 17 + i * 4;
                extents.push(u32::from_le_bytes(bytes[off..off + 4].try_into().unwrap()));
            }
            Ok(ChunkExtentMeta {
                len,
                sealed: flag == 1,
                crc,
                extents,
                block_extents: ExtentList::Empty,
            })
        }
        2 | 3 => {
            let expected = ext_count
                .checked_mul(12)
                .and_then(|n| n.checked_add(17))
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "ChunkExtentMeta v2 ext_count overflow",
                    )
                })?;
            if bytes.len() != expected {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "ChunkExtentMeta v2 length mismatch: got {}, expected {expected}",
                        bytes.len()
                    ),
                ));
            }
            let mut block_extents = ExtentList::Empty;
            for i in 0..ext_count {
                let off = 17 + i * 12;
                let offset_blocks = u64::from_le_bytes(bytes[off..off + 8].try_into().unwrap());
                let len_blocks = u32::from_le_bytes(bytes[off + 8..off + 12].try_into().unwrap());
                block_extents.push(Extent::new(offset_blocks, len_blocks));
            }
            Ok(ChunkExtentMeta {
                len,
                sealed: flag == 3,
                crc,
                extents: Vec::new(),
                block_extents,
            })
        }
        other => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid sealed flag: {other}"),
        )),
    }
}

/// Format parameters for creating a new sharded extent store.
#[derive(Clone, Debug)]
pub struct ExtentFormatConfig {
    pub device_class: DeviceClass,
    pub shard_count: Option<u16>,
    pub alloc_unit_bytes: u64,
    pub unit_count: u32,
    pub shard_meta_len: u64,
}

/// Format a brand-new sharded extent store on `path`.
///
/// Writes A/B `ExtentSuperblock`s and initializes `M` empty `morze-mdb` shard regions
/// (dual 4 KiB `MZMD` Manifests + zeroed `MZWL` delta WAL ring).
pub fn format_extent_store(path: &Path, cfg: &ExtentFormatConfig) -> io::Result<ExtentSuperblock> {
    let shard_count = cfg
        .shard_count
        .unwrap_or_else(|| default_shard_count(cfg.device_class));
    let sb = ExtentSuperblock::new(
        cfg.device_class,
        shard_count,
        cfg.alloc_unit_bytes,
        cfg.unit_count,
        cfg.shard_meta_len,
    )?;

    let is_block = std::fs::metadata(path)
        .map(|m| {
            use std::os::unix::fs::FileTypeExt;
            m.file_type().is_block_device()
        })
        .unwrap_or(false);

    let file = Arc::new(if is_block {
        OpenOptions::new().read(true).write(true).open(path)?
    } else {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?
    });
    if is_block {
        const BLKGETSIZE64: libc::c_ulong = 0x8008_1272;
        let mut dev_bytes: u64 = 0;
        let rc = unsafe { libc::ioctl(file.as_raw_fd(), BLKGETSIZE64, &mut dev_bytes) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        if dev_bytes < sb.total_bytes() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "block device too small: {dev_bytes} bytes < required {} bytes",
                    sb.total_bytes()
                ),
            ));
        }
        // Best-effort format-time TRIM (chunked in 1 GiB ranges) for raw NVMe
        // block devices so the data region starts discarded.
        if cfg.device_class == DeviceClass::Nvme {
            const BLKDISCARD: libc::c_ulong = 0x1277;
            const CHUNK: u64 = 1024 * 1024 * 1024;
            let mut off = sb.data_offset;
            let end = sb.total_bytes();
            while off < end {
                let len = (end - off).min(CHUNK);
                let range: [u64; 2] = [off, len];
                let _ = unsafe { libc::ioctl(file.as_raw_fd(), BLKDISCARD, range.as_ptr()) };
                off += len;
            }
        }
    } else {
        file.set_len(sb.total_bytes())?;
    }

    let sb_block = sb.encode_block();
    file.write_all_at(&sb_block, EXTENT_SB_A_OFFSET)?;
    file.write_all_at(&sb_block, EXTENT_SB_B_OFFSET)?;

    let default_manifest = Manifest::default().encode();
    let layout = shard_layout(sb.shard_meta_len)?;
    let zero_buf = vec![0u8; 64 * 1024];
    for s in 0..sb.shard_count {
        let base = sb.meta_offset + s as u64 * sb.shard_meta_len;
        file.write_all_at(&default_manifest, base + MANIFEST_A_OFFSET)?;
        file.write_all_at(&default_manifest, base + MANIFEST_B_OFFSET)?;
        let mut off = 0u64;
        while off < layout.wal_len {
            let chunk = ((layout.wal_len - off) as usize).min(zero_buf.len());
            file.write_all_at(&zero_buf[..chunk], base + layout.wal_offset + off)?;
            off += chunk as u64;
        }
    }

    file.sync_all()?;
    Ok(sb)
}

pub(super) struct ShardHandle {
    pub(super) shard_id: u16,
    pub(super) base_offset: u64,
    pub(super) layout: ShardLayout,
    pub(super) mdb: Mdb,
    pub(super) file: Arc<File>,
    pub(super) usable_cap: u64,
    pub(super) wal_dirty: bool,
    pub(super) wal_bytes_since_cow: u64,
    /// Recovered `(pool_id, chunk_id) -> ChunkExtentMeta` snapshot populated
    /// during `open_checked` for `fsck_extent_store` and `open_lanes`.
    pub(super) recovered_entries: Vec<(u32, ChunkId, ChunkExtentMeta)>,
    #[cfg(test)]
    pub(super) forced_used_bytes: Option<u64>,
}

impl ShardHandle {
    pub(super) fn open_checked(
        file: Arc<File>,
        sb: &ExtentSuperblock,
        shard_id: u16,
    ) -> io::Result<Self> {
        let base_offset = sb.meta_offset + shard_id as u64 * sb.shard_meta_len;
        let layout = shard_layout(sb.shard_meta_len)?;
        let usable_cap = (layout.page_count as u64) * (MDB_PAGE_SIZE as u64);

        let mut manifest_a = [0u8; MDB_PAGE_SIZE];
        let mut manifest_b = [0u8; MDB_PAGE_SIZE];
        file.read_exact_at(&mut manifest_a, base_offset + MANIFEST_A_OFFSET)?;
        file.read_exact_at(&mut manifest_b, base_offset + MANIFEST_B_OFFSET)?;

        let Some((manifest, _slot)) = Manifest::pick_latest(&manifest_a, &manifest_b) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("shard {shard_id} manifests are invalid or unformatted"),
            ));
        };

        let mut wal_bytes = vec![0u8; layout.wal_len as usize];
        file.read_exact_at(&mut wal_bytes, base_offset + layout.wal_offset)?;

        let read_page = |pid: u32| -> io::Result<Vec<u8>> {
            if pid >= layout.page_count {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("shard {shard_id} page {pid} out of bounds"),
                ));
            }
            let mut buf = vec![0u8; MDB_PAGE_SIZE];
            file.read_exact_at(&mut buf, base_offset + layout.page_dev_off(pid))?;
            Ok(buf)
        };

        let max_cached_pages = (layout.page_count as usize).max(1024);
        let mdb = Mdb::recover(
            layout,
            max_cached_pages,
            &manifest_a,
            &manifest_b,
            &wal_bytes,
            read_page,
        )
        .map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("shard {shard_id} integrity check failed on open: {e}"),
            )
        })?;

        // Build recovered entry list by walking the committed B+tree pages and
        // replaying valid WAL delta frames with `seq > manifest.wal_checkpoint_seq`.
        let mut map: BTreeMap<(u32, ChunkId), ChunkExtentMeta> = BTreeMap::new();
        if manifest.root_page != EMPTY_PAGE {
            let mut stack = vec![manifest.root_page];
            while let Some(pid) = stack.pop() {
                let raw = read_page(pid)?;
                let decoded = Page::decode(pid, &raw)?;
                match decoded.kind {
                    NodeKind::Internal { children, .. } => {
                        for c in children {
                            stack.push(c);
                        }
                    }
                    NodeKind::Leaf { entries } => {
                        for (k, v) in entries {
                            let (pool_id, cid) = decode_chunk_key(&k)?;
                            let meta = decode_extent_meta(&v)?;
                            map.insert((pool_id, cid), meta);
                        }
                    }
                }
            }
        }

        let start_off = if (manifest.wal_tail_off as u64) < layout.wal_len
            && manifest.wal_tail_off.is_multiple_of(MDB_PAGE_SIZE as u32)
        {
            manifest.wal_tail_off as usize
        } else {
            0
        };
        let (frames, _last_seq, _tail_off) =
            scan_wal(&wal_bytes, start_off, manifest.wal_checkpoint_seq);
        let mut wal_bytes_since_cow = 0u64;
        for (_seq, ops) in frames {
            wal_bytes_since_cow += MDB_PAGE_SIZE as u64;
            for op in ops {
                match op {
                    WalOp::Put(k, v) => {
                        let (pool_id, cid) = decode_chunk_key(&k)?;
                        let meta = decode_extent_meta(&v)?;
                        map.insert((pool_id, cid), meta);
                    }
                    WalOp::Delete(k) => {
                        let (pool_id, cid) = decode_chunk_key(&k)?;
                        map.remove(&(pool_id, cid));
                    }
                }
            }
        }

        let recovered_entries = map
            .into_iter()
            .map(|((pool_id, cid), meta)| (pool_id, cid, meta))
            .collect();

        Ok(Self {
            shard_id,
            base_offset,
            layout,
            mdb,
            file,
            usable_cap,
            wal_dirty: false,
            wal_bytes_since_cow,
            recovered_entries,
            #[cfg(test)]
            forced_used_bytes: None,
        })
    }

    pub(super) fn allocated_bytes(&self) -> io::Result<u64> {
        #[cfg(test)]
        if let Some(forced) = self.forced_used_bytes {
            return Ok(forced);
        }
        Ok((self.mdb.committed_page_count() as u64) * (MDB_PAGE_SIZE as u64))
    }

    pub(super) fn check_headroom(&self) -> io::Result<()> {
        let used = self.allocated_bytes()?;
        if used.saturating_mul(META_HEADROOM_DEN) >= self.usable_cap.saturating_mul(META_HEADROOM_NUM)
        {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                format!(
                    "shard {} metadata headroom reached ({used}/{} bytes, >= 90%)",
                    self.shard_id, self.usable_cap
                ),
            ));
        }
        Ok(())
    }

    pub(super) fn read_page_sync(&self, page_id: u32) -> io::Result<Vec<u8>> {
        if page_id >= self.layout.page_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("shard {} page {page_id} out of bounds", self.shard_id),
            ));
        }
        let mut buf = vec![0u8; MDB_PAGE_SIZE];
        self.file
            .read_exact_at(&mut buf, self.base_offset + self.layout.page_dev_off(page_id))?;
        Ok(buf)
    }

    fn fault_in_key_path(&mut self, key: &[u8]) -> io::Result<()> {
        let mut hops = 0usize;
        loop {
            match self.mdb.get(key) {
                morze_mdb::GetResult::Hit(_) => return Ok(()),
                morze_mdb::GetResult::NeedPage { page_id, .. } => {
                    let buf = self.read_page_sync(page_id)?;
                    self.mdb.on_page_loaded(page_id, &buf)?;
                    hops += 1;
                    if hops >= 128 {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "shard {} exceeded max B+tree fault-in depth ({hops})",
                                self.shard_id
                            ),
                        ));
                    }
                }
            }
        }
    }

    pub(super) fn mdb_put_in_pool(
        &mut self,
        pool_id: u32,
        chunk_id: ChunkId,
        meta: &ChunkExtentMeta,
    ) -> io::Result<()> {
        let key = encode_chunk_key(pool_id, chunk_id);
        let encoded = encode_extent_meta(meta);
        match self.mdb.put(&key, &encoded) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                self.fault_in_key_path(&key)?;
                self.mdb.put(&key, &encoded)?;
            }
            Err(e) => return Err(e),
        }
        self.wal_dirty = true;
        Ok(())
    }

    pub(super) fn mdb_delete_in_pool(
        &mut self,
        pool_id: u32,
        chunk_id: ChunkId,
    ) -> io::Result<bool> {
        let key = encode_chunk_key(pool_id, chunk_id);
        let deleted = match self.mdb.delete(&key) {
            Ok(d) => d,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                self.fault_in_key_path(&key)?;
                self.mdb.delete(&key)?
            }
            Err(e) => return Err(e),
        };
        if deleted {
            self.wal_dirty = true;
        }
        Ok(deleted)
    }

    pub(super) fn needs_cow_flush(&self) -> bool {
        self.wal_bytes_since_cow >= self.layout.wal_len / 2
    }

    pub(super) fn all_chunks_with_pools(&self) -> io::Result<Vec<(u32, ChunkId, ChunkExtentMeta)>> {
        Ok(self.recovered_entries.clone())
    }

    #[cfg(test)]
    pub(super) fn flush_wal_sync_for_test(&mut self) -> io::Result<()> {
        if let Some(wf) = self.mdb.prepare_wal_flush() {
            let res = self
                .file
                .write_all_at(&wf.data, self.base_offset + wf.dev_off)
                .and_then(|()| self.file.sync_data());
            match res {
                Ok(()) => {
                    self.mdb.commit_wal_flush(wf.seq);
                    self.wal_bytes_since_cow += wf.data.len() as u64;
                }
                Err(e) => {
                    self.mdb.abort_wal_flush(wf.seq);
                    return Err(e);
                }
            }
        }
        self.wal_dirty = false;
        Ok(())
    }
}

/// Per-lane handle owning shards `{ s in 0..M | s % K == L }`, its own
/// `BlockDevice` fd, and its own lock-free `LaneUnitCache`.
pub struct LaneExtentStore {
    lane: usize,
    shard_ids: Vec<u16>,
    shards: Vec<Option<ShardHandle>>,
    index: FxHashMap<(u16, u32, ChunkId), ChunkExtentMeta>,
    pool_keys: BTreeSet<(u32, ChunkId)>,
    dev: BlockDevice,
    unit_cache: LaneUnitCache,
    zone_alloc: LaneZoneAllocator,
    superblock: ExtentSuperblock,
    data_offset: u64,
    alloc_unit_bytes: u64,
    dev_scratch: Vec<DevCompletion>,
    read_fixed_copyout_ops: u64,
    flush_policy: FlushPolicy,
    dirty: bool,
    last_sync: std::time::Instant,
    tail_cache: FxHashMap<(u16, u32, ChunkId), TailBlock>,
    tail_cache_slots: Vec<Option<(u16, u32, ChunkId)>>,
    tail_cache_free: Vec<usize>,
    tail_cache_hand: usize,
    inflight_writes: FxHashMap<u64, PendingWrite>,
    dev_to_op: FxHashMap<u64, u64>,
    awaiting_sync: Vec<AwaitingSyncOp>,
    sync_inflight: bool,
    meta_ops: FxHashMap<u64, MetaIoKind>,
    wal_batch: Option<WalBatchInflight>,
    next_wal_batch_id: u64,
    pending_wal_writes: VecDeque<PendingWalWrite>,
    retired_pending: RetiredExtents,
    cow_inflight: Option<CowInflight>,
    last_cow_err: Option<io::Error>,
    unsynced_bytes: u64,
    next_synth_token: u64,
    staging: Option<StagingBatch>,
    staging_reads: Vec<(u64, bytes::Bytes)>,
    staging_buf_bytes: usize,
    buf_pool_4k: Arc<crate::device::AlignedBufPool>,
    buf_pool_64k: Arc<crate::device::AlignedBufPool>,
    buf_pool_2m: Arc<crate::device::AlignedBufPool>,
    /// Whether `RWF_DSYNC` is supported for `MZWL` WAL writes on this device/fs.
    /// Automatically falls back to normal write + `PostWalSync` on `EINVAL`/`EOPNOTSUPP`.
    wal_write_dsync: bool,
}

impl LaneExtentStore {
    pub fn lane(&self) -> usize {
        self.lane
    }

    pub fn set_flush_policy(&mut self, policy: FlushPolicy) {
        if matches!(policy, FlushPolicy::Durable { .. })
            && self.staging_buf_bytes > DEFAULT_STAGING_BUF_BYTES
        {
            eprintln!(
                "diskio: lane {} staging_buf_bytes ({} KiB) > {} KiB with FlushPolicy::Durable may increase commit latency and reduce throughput",
                self.lane,
                self.staging_buf_bytes / 1024,
                DEFAULT_STAGING_BUF_BYTES / 1024,
            );
        }
        self.flush_policy = policy;
    }

    /// Configure the per-shard `morze-mdb` clean page cache cap on this lane.
    /// Excess clean pages are evicted immediately; dirty pages and each
    /// shard's root page stay pinned.
    pub fn set_mdb_max_cached_pages(&mut self, max_cached_pages: usize) {
        for sh in self.shards.iter_mut().flatten() {
            sh.mdb.set_max_cached_pages(max_cached_pages);
        }
    }

    /// Return the current maximum number of clean cached `morze-mdb` pages
    /// for `shard`, or `None` if this lane does not own `shard`.
    pub fn mdb_max_cached_pages(&self, shard: u16) -> Option<usize> {
        self.shards
            .get(shard as usize)
            .and_then(|s| s.as_ref())
            .map(|sh| sh.mdb.max_cached_pages())
    }

    pub fn staging_buf_bytes(&self) -> usize {
        self.staging_buf_bytes
    }

    pub fn set_staging_buf_bytes(&mut self, bytes: usize) -> io::Result<usize> {
        if bytes < PACKED_THRESHOLD_BYTES || !bytes.is_multiple_of(ALIGN as usize) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "staging_buf_bytes ({bytes}) must be >= {PACKED_THRESHOLD_BYTES} and a multiple of {ALIGN}"
                ),
            ));
        }
        if self.staging.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot change staging_buf_bytes while a staging batch is active",
            ));
        }
        let max_bytes =
            (self.alloc_unit_bytes.min(usize::MAX as u64) as usize) & !(ALIGN as usize - 1);
        let effective = if max_bytes >= PACKED_THRESHOLD_BYTES && bytes > max_bytes {
            eprintln!(
                "diskio: lane {} staging_buf_bytes ({} KiB) exceeds alloc_unit_bytes ({} KiB); clamping to {} KiB",
                self.lane,
                bytes / 1024,
                max_bytes / 1024,
                max_bytes / 1024,
            );
            max_bytes
        } else {
            bytes
        };
        if effective > DEFAULT_STAGING_BUF_BYTES
            && matches!(self.flush_policy, FlushPolicy::Durable { .. })
        {
            eprintln!(
                "diskio: lane {} staging_buf_bytes ({} KiB) > {} KiB with FlushPolicy::Durable may increase commit latency and reduce throughput",
                self.lane,
                effective / 1024,
                DEFAULT_STAGING_BUF_BYTES / 1024,
            );
        }
        if effective != self.staging_buf_bytes {
            self.staging_buf_bytes = effective;
            self.buf_pool_2m = crate::device::AlignedBufPool::new(effective, 8);
        }
        Ok(effective)
    }

    pub fn flush_policy(&self) -> FlushPolicy {
        self.flush_policy
    }

    #[inline]
    fn tail_cache_get(&mut self, key: &(u16, u32, ChunkId)) -> Option<&TailBlock> {
        let tb = self.tail_cache.get_mut(key)?;
        tb.referenced = true;
        Some(tb)
    }

    #[inline]
    fn tail_cache_remove(&mut self, key: &(u16, u32, ChunkId)) {
        if let Some(tb) = self.tail_cache.remove(key) {
            if let Some(slot) = self.tail_cache_slots.get_mut(tb.slot) {
                *slot = None;
                self.tail_cache_free.push(tb.slot);
            }
        }
    }

    fn tail_cache_insert(&mut self, key: (u16, u32, ChunkId), mut block: TailBlock) {
        if let Some(existing) = self.tail_cache.get_mut(&key) {
            existing.aligned_dev_off = block.aligned_dev_off;
            existing.valid_len = block.valid_len;
            existing.data = block.data;
            existing.referenced = true;
            return;
        }
        let slot = if let Some(idx) = self.tail_cache_free.pop() {
            self.tail_cache_slots[idx] = Some(key);
            idx
        } else if self.tail_cache_slots.len() < TAIL_CACHE_CAP {
            let idx = self.tail_cache_slots.len();
            self.tail_cache_slots.push(Some(key));
            idx
        } else {
            let cap = self.tail_cache_slots.len();
            loop {
                let idx = self.tail_cache_hand;
                self.tail_cache_hand = if idx + 1 >= cap { 0 } else { idx + 1 };
                match self.tail_cache_slots[idx] {
                    None => {
                        self.tail_cache_slots[idx] = Some(key);
                        break idx;
                    }
                    Some(old_key) => {
                        if let Some(tb) = self.tail_cache.get_mut(&old_key) {
                            if tb.referenced {
                                tb.referenced = false;
                                continue;
                            }
                        }
                        self.tail_cache.remove(&old_key);
                        self.tail_cache_slots[idx] = Some(key);
                        break idx;
                    }
                }
            }
        };
        block.slot = slot;
        block.referenced = false;
        self.tail_cache.insert(key, block);
    }

    pub fn shard_ids(&self) -> &[u16] {
        &self.shard_ids
    }

    pub fn superblock(&self) -> &ExtentSuperblock {
        &self.superblock
    }

    pub fn device_class(&self) -> io::Result<DeviceClass> {
        self.superblock.device_class_enum()
    }

    pub(super) fn index_insert(&mut self, key: (u16, u32, ChunkId), meta: ChunkExtentMeta) {
        self.index.insert(key, meta);
        self.pool_keys.insert((key.1, key.2));
    }

    pub(super) fn index_remove(
        &mut self,
        key: &(u16, u32, ChunkId),
    ) -> Option<ChunkExtentMeta> {
        let removed = self.index.remove(key)?;
        let still_present = self.shard_ids.len() > 1
            && self
                .shard_ids
                .iter()
                .any(|&s| s != key.0 && self.index.contains_key(&(s, key.1, key.2)));
        if !still_present {
            self.pool_keys.remove(&(key.1, key.2));
        }
        Some(removed)
    }

    pub fn used_bytes(&self) -> u64 {
        self.index.values().map(|m| m.len).sum()
    }

    pub fn standby_len(&self) -> usize {
        self.unit_cache.standby_len()
    }

    pub fn drain_standby(&mut self) {
        self.unit_cache.drain_grants();
    }

    pub fn shard_meta_used_bytes(&self, shard: u16) -> io::Result<u64> {
        self.shard(shard)?.allocated_bytes()
    }

    pub fn shard_meta_capacity_bytes(&self, shard: u16) -> io::Result<u64> {
        Ok(self.shard(shard)?.usable_cap)
    }

    pub fn meta(&self, shard: u16, chunk_id: ChunkId) -> io::Result<Option<ChunkExtentMeta>> {
        let _ = self.shard(shard)?;
        Ok(self.index.get(&(shard, 0, chunk_id)).cloned())
    }

    pub(super) fn shard(&self, shard: u16) -> io::Result<&ShardHandle> {
        self.shards
            .get(shard as usize)
            .and_then(|s| s.as_ref())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("shard {shard} is not owned by lane {}", self.lane),
                )
            })
    }

    pub(super) fn shard_mut(&mut self, shard: u16) -> io::Result<&mut ShardHandle> {
        let lane = self.lane;
        self.shards
            .get_mut(shard as usize)
            .and_then(|s| s.as_mut())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("shard {shard} is not owned by lane {lane}"),
                )
            })
    }

    /// Attach the lane's shared `laneio` ring to this store's `BlockDevice`.
    pub fn attach_lane(&self, source: Arc<dyn laneio::Source>) -> io::Result<()> {
        self.dev.attach_lane(source)
    }

    /// Detach the lane's shared `laneio` ring.
    pub fn detach_lane(&self) -> io::Result<()> {
        self.dev.detach_lane()
    }

    /// Flush queued SQEs on the attached lane ring immediately.
    pub fn submit_pending_now(&self) {
        self.dev.submit_pending_now();
    }

    /// Whether any async read, write, staging, WAL, CoW, sync, or retired
    /// extent work is currently pending or in flight on this store.
    pub fn has_inflight_io(&self) -> bool {
        self.dev.has_inflight()
            || self.staging.is_some()
            || !self.staging_reads.is_empty()
            || !self.inflight_writes.is_empty()
            || !self.awaiting_sync.is_empty()
            || self.sync_inflight
            || self.wal_batch.is_some()
            || self.cow_inflight.is_some()
            || !self.meta_ops.is_empty()
            || !self.pending_wal_writes.is_empty()
            || !self.retired_pending.is_empty()
            || self.has_dirty_wal_shards()
    }

    /// Number of `ReadFixed` completions copied out to release scarce pool slots.
    pub fn read_fixed_copyout_ops(&self) -> u64 {
        self.read_fixed_copyout_ops
    }

    /// Take the most recent async CoW B+tree checkpoint flush error, if any.
    pub fn take_last_cow_err(&mut self) -> Option<io::Error> {
        self.last_cow_err.take()
    }
}

impl Drop for LaneExtentStore {
    fn drop(&mut self) {
        if !self.dev.attached() && self.has_inflight_io() {
            let _ = self.quiesce();
        }
    }
}

#[cfg(test)]
mod metadata_overflow_tests {
    use super::*;

    #[test]
    fn decode_extent_meta_rejects_ext_count_overflow() {
        for flag in [0u8, 1u8, 2u8, 3u8] {
            let mut raw = [0u8; 17];
            raw[8] = flag;
            raw[13..17].copy_from_slice(&u32::MAX.to_le_bytes());
            let err = decode_extent_meta(&raw).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        }
    }

    #[test]
    fn decode_block_rejects_total_bytes_overflow() {
        let sb = ExtentSuperblock {
            magic: EXTENT_SB_MAGIC,
            version: EXTENT_SB_VERSION,
            device_class: device_class_to_u8(DeviceClass::Nvme),
            shard_count: 1,
            alloc_unit_bytes: 1 << 62,
            unit_count: 16,
            meta_offset: EXTENT_META_OFFSET,
            shard_meta_len: 4096,
            data_offset: 4096,
            crc: 0,
        };
        let block = sb.encode_block();
        let err = ExtentSuperblock::decode_block(&block).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("overflow"));
    }
}
