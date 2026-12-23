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

use std::collections::{BTreeMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::os::unix::io::AsRawFd;
use std::path::Path;
use std::sync::Arc;

use morze_mdb::manifest::{Manifest, MANIFEST_A_OFFSET, MANIFEST_B_OFFSET};
use morze_mdb::page::{NodeKind, Page};
use morze_mdb::wal::{scan_wal, WalOp};
use morze_mdb::{CowFlush, Mdb, ShardLayout, EMPTY_PAGE, PAGE_SIZE as MDB_PAGE_SIZE};

use crate::device::{AlignedBuf, BlockDevice, DevCompletion, DeviceConfig, FlushPolicy, IoMode, ALIGN};
use crate::extent_alloc::{
    Extent, ExtentList, HierarchicalBitmap, LaneZoneAllocator, ZoneKind, ZoneState,
    EXTENT_BLOCK_SIZE,
};
use crate::unit_manager::{
    DeviceClass, LaneUnitCache, OsDiscarder, UnitId, UnitManagerConfig, UnitManagerHandle,
};
use crate::wal::{self, WalRecord};
use crate::FxHashMap;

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
/// Per-lane coalesced staging write buffer size (2 MiB).
const STAGING_BUF_BYTES: usize = 2 * 1024 * 1024;
/// Writes up to this size use `ZoneKind::Packed` sequential packing.
const PACKED_THRESHOLD_BYTES: usize = 64 * 1024;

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

struct PendingWalWrite {
    shard: u16,
    dev_off: u64,
    buf: Arc<AlignedBuf>,
    len: usize,
}

struct PendingMetaUpdate {
    shard: u16,
    pool_id: u32,
    chunk_id: ChunkId,
    meta: ChunkExtentMeta,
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
    /// Additional ops coalesced into the same sequential staging SQE.
    extra_ops: Vec<StagingOp>,
}

struct AwaitingSyncOp {
    token: u64,
    new_len: u64,
}

enum MetaIoKind {
    WalWrite,
    PreWalDataSync {
        covered_ops: Vec<AwaitingSyncOp>,
        covered_bytes: u64,
        covered_retired: RetiredExtents,
    },
    PostWalSync {
        covered_ops: Vec<AwaitingSyncOp>,
        covered_bytes: u64,
        covered_retired: RetiredExtents,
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
    remaining_writes: usize,
    covered_ops: Vec<AwaitingSyncOp>,
    covered_bytes: u64,
    covered_retired: RetiredExtents,
    need_post_sync: bool,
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
        self.data_offset + self.unit_count as u64 * self.alloc_unit_bytes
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
            let expected = 17 + ext_count * 4;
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
            let expected = 17 + ext_count * 12;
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

struct ShardHandle {
    shard_id: u16,
    base_offset: u64,
    layout: ShardLayout,
    mdb: Mdb,
    file: Arc<File>,
    usable_cap: u64,
    wal_dirty: bool,
    wal_bytes_since_cow: u64,
    /// Recovered `(pool_id, chunk_id) -> ChunkExtentMeta` snapshot populated
    /// during `open_checked` for `fsck_extent_store` and `open_lanes`.
    recovered_entries: Vec<(u32, ChunkId, ChunkExtentMeta)>,
    #[cfg(test)]
    forced_used_bytes: Option<u64>,
}

impl ShardHandle {
    fn open_checked(file: Arc<File>, sb: &ExtentSuperblock, shard_id: u16) -> io::Result<Self> {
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

    fn allocated_bytes(&self) -> io::Result<u64> {
        #[cfg(test)]
        if let Some(forced) = self.forced_used_bytes {
            return Ok(forced);
        }
        Ok((self.mdb.committed_page_count() as u64) * (MDB_PAGE_SIZE as u64))
    }

    fn check_headroom(&self) -> io::Result<()> {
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

    fn mdb_put_in_pool(
        &mut self,
        pool_id: u32,
        chunk_id: ChunkId,
        meta: &ChunkExtentMeta,
    ) -> io::Result<()> {
        let key = encode_chunk_key(pool_id, chunk_id);
        let encoded = encode_extent_meta(meta);
        self.mdb.put(&key, &encoded)?;
        self.wal_dirty = true;
        Ok(())
    }

    fn mdb_delete_in_pool(&mut self, pool_id: u32, chunk_id: ChunkId) -> io::Result<bool> {
        let key = encode_chunk_key(pool_id, chunk_id);
        let deleted = self.mdb.delete(&key)?;
        if deleted {
            self.wal_dirty = true;
        }
        Ok(deleted)
    }

    fn needs_cow_flush(&self) -> bool {
        self.wal_bytes_since_cow >= self.layout.wal_len / 2
    }

    fn all_chunks_with_pools(&self) -> io::Result<Vec<(u32, ChunkId, ChunkExtentMeta)>> {
        Ok(self.recovered_entries.clone())
    }

    #[cfg(test)]
    fn flush_wal_sync_for_test(&mut self) -> io::Result<()> {
        if let Some(wf) = self.mdb.prepare_wal_flush() {
            self.file
                .write_all_at(&wf.data, self.base_offset + wf.dev_off)?;
            self.file.sync_data()?;
            self.wal_bytes_since_cow += wf.data.len() as u64;
        }
        self.wal_dirty = false;
        Ok(())
    }
}

/// Result of `fsck_extent_store`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExtentFsckReport {
    pub superblock: ExtentSuperblock,
    pub chunk_count: u64,
    pub used_units: u32,
    pub free_units: u32,
}

/// Scan all `M` shards, verify bounds and disjoint `UnitId` ownership, and
/// return the list of referenced `UnitId`s along with summary counts.
fn verify_and_collect_units(
    sb: &ExtentSuperblock,
    shards: &[ShardHandle],
) -> io::Result<(Vec<UnitId>, u64)> {
    let zone_blocks = sb.alloc_unit_bytes / EXTENT_BLOCK_SIZE;
    let total_blocks = sb.unit_count as u64 * zone_blocks;
    let mut owners: Vec<Option<(u16, u32, ChunkId)>> = vec![None; sb.unit_count as usize];
    let mut unit_used = vec![false; sb.unit_count as usize];
    type BlockOwnerRange = (u32, u32, u16, u32, ChunkId);
    let mut unit_block_ranges: FxHashMap<UnitId, Vec<BlockOwnerRange>> = FxHashMap::default();
    let mut referenced = Vec::new();
    let mut chunk_count = 0u64;

    for shard in shards {
        let entries = shard.all_chunks_with_pools()?;
        chunk_count += entries.len() as u64;
        for (pool_id, cid, meta) in entries {
            for &unit in &meta.extents {
                if unit >= sb.unit_count {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "out-of-bounds UnitId {unit} (>= {}) in shard {} pool {pool_id} chunk {cid:#x}",
                            sb.unit_count, shard.shard_id
                        ),
                    ));
                }
                if let Some((prev_shard, prev_pool, prev_cid)) = owners[unit as usize] {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "duplicate UnitId {unit}: owned by shard {prev_shard} pool {prev_pool} chunk {prev_cid:#x} and shard {} pool {pool_id} chunk {cid:#x}",
                            shard.shard_id
                        ),
                    ));
                }
                if unit_block_ranges.contains_key(&unit) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "UnitId {unit} mixes legacy unit and variable extent ownership in shard {} pool {pool_id} chunk {cid:#x}",
                            shard.shard_id
                        ),
                    ));
                }
                owners[unit as usize] = Some((shard.shard_id, pool_id, cid));
                if !unit_used[unit as usize] {
                    unit_used[unit as usize] = true;
                    referenced.push(unit);
                }
            }
            for ext in meta.block_extents.as_slice() {
                if ext.end_blocks() > total_blocks {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "out-of-bounds block extent {}..{} (>= {total_blocks}) in shard {} pool {pool_id} chunk {cid:#x}",
                            ext.offset_blocks, ext.end_blocks(), shard.shard_id
                        ),
                    ));
                }
                let mut cur = ext.offset_blocks;
                let end = ext.end_blocks();
                while cur < end {
                    let unit = (cur / zone_blocks) as UnitId;
                    let zbase = unit as u64 * zone_blocks;
                    let part_end = end.min(zbase + zone_blocks);
                    let rel_start = (cur - zbase) as u32;
                    let rel_end = (part_end - zbase) as u32;
                    if let Some((prev_shard, prev_pool, prev_cid)) = owners[unit as usize] {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "UnitId {unit} overlaps legacy owner shard {prev_shard} pool {prev_pool} chunk {prev_cid:#x} with shard {} pool {pool_id} chunk {cid:#x}",
                                shard.shard_id
                            ),
                        ));
                    }
                    let ranges = unit_block_ranges.entry(unit).or_default();
                    ranges.push((rel_start, rel_end, shard.shard_id, pool_id, cid));
                    if !unit_used[unit as usize] {
                        unit_used[unit as usize] = true;
                        referenced.push(unit);
                    }
                    cur = part_end;
                }
            }
        }
    }

    for (unit, mut ranges) in unit_block_ranges {
        ranges.sort_unstable_by_key(|r| r.0);
        for pair in ranges.windows(2) {
            if pair[0].1 > pair[1].0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "overlapping block extent in UnitId {unit}: [{}, {}) (shard {} pool {} chunk {:#x}) and [{}, {}) (shard {} pool {} chunk {:#x})",
                        pair[0].0, pair[0].1, pair[0].2, pair[0].3, pair[0].4,
                        pair[1].0, pair[1].1, pair[1].2, pair[1].3, pair[1].4
                    ),
                ));
            }
        }
    }

    Ok((referenced, chunk_count))
}

/// Verify A/B superblocks, open all `M` shards with integrity check, and check
/// disjoint `UnitId` ownership and bounds.
pub fn fsck_extent_store(path: &Path) -> io::Result<ExtentFsckReport> {
    let file = Arc::new(OpenOptions::new().read(true).write(true).open(path)?);
    let sb = load_superblock(&file)?;

    let mut shards = Vec::with_capacity(sb.shard_count as usize);
    for s in 0..sb.shard_count {
        shards.push(ShardHandle::open_checked(Arc::clone(&file), &sb, s)?);
    }

    let (referenced, chunk_count) = verify_and_collect_units(&sb, &shards)?;
    let used_units = referenced.len() as u32;
    let free_units = sb.unit_count.saturating_sub(used_units);

    Ok(ExtentFsckReport {
        superblock: sb,
        chunk_count,
        used_units,
        free_units,
    })
}

/// Per-lane handle owning shards `{ s in 0..M | s % K == L }`, its own
/// `BlockDevice` fd, and its own lock-free `LaneUnitCache`.
pub struct LaneExtentStore {
    lane: usize,
    shard_ids: Vec<u16>,
    shards: FxHashMap<u16, ShardHandle>,
    index: FxHashMap<(u16, u32, ChunkId), ChunkExtentMeta>,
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
    inflight_writes: FxHashMap<u64, PendingWrite>,
    dev_to_op: FxHashMap<u64, u64>,
    awaiting_sync: Vec<AwaitingSyncOp>,
    sync_inflight: bool,
    meta_ops: FxHashMap<u64, MetaIoKind>,
    wal_batch: Option<WalBatchInflight>,
    pending_wal_writes: VecDeque<PendingWalWrite>,
    retired_pending: RetiredExtents,
    cow_inflight: Option<CowInflight>,
    unsynced_bytes: u64,
    next_synth_token: u64,
    staging: Option<StagingBatch>,
    wal_buf: Vec<u8>,
    wal_records: Vec<WalRecord>,
    wal_seq: u64,
    buf_pool_4k: Arc<crate::device::AlignedBufPool>,
    buf_pool_64k: Arc<crate::device::AlignedBufPool>,
    buf_pool_2m: Arc<crate::device::AlignedBufPool>,
}

impl LaneExtentStore {
    pub fn lane(&self) -> usize {
        self.lane
    }

    pub fn set_flush_policy(&mut self, policy: FlushPolicy) {
        self.flush_policy = policy;
    }

    pub fn flush_policy(&self) -> FlushPolicy {
        self.flush_policy
    }

    /// Flush dirty writes when `FlushPolicy::Durable { commit_ms }` is active
    /// and at least `commit_ms` has elapsed since the last sync.
    pub fn maybe_group_commit(&mut self) -> io::Result<()> {
        if let FlushPolicy::Durable { commit_ms } = self.flush_policy {
            if self.dirty
                && self.last_sync.elapsed() >= std::time::Duration::from_millis(commit_ms)
            {
                self.flush_file_data()?;
                self.flush_all_wal_sync()?;
                self.dirty = false;
                self.last_sync = std::time::Instant::now();
            }
        }
        Ok(())
    }

    fn flush_shard_wal_sync(&mut self, shard: u16) -> io::Result<()> {
        // Flush any previously retained async WAL frames for this shard first
        // so WAL sequence order is strictly preserved.
        let mut remaining_wal = VecDeque::with_capacity(self.pending_wal_writes.len());
        while let Some(pw) = self.pending_wal_writes.pop_front() {
            if pw.shard == shard {
                let Some(sh) = self.shards.get_mut(&shard) else {
                    remaining_wal.push_back(pw);
                    continue;
                };
                let res = if self.dev.attached() {
                    sh.file
                        .write_all_at(&pw.buf.as_slice()[..pw.len], pw.dev_off)
                        .and_then(|()| sh.file.sync_data())
                } else {
                    self.dev
                        .write_all_sync(pw.dev_off, &pw.buf.as_slice()[..pw.len])
                };
                if let Err(e) = res {
                    remaining_wal.push_front(pw);
                    remaining_wal.extend(self.pending_wal_writes.drain(..));
                    self.pending_wal_writes = remaining_wal;
                    return Err(e);
                }
                sh.wal_bytes_since_cow += pw.len as u64;
            } else {
                remaining_wal.push_back(pw);
            }
        }
        self.pending_wal_writes = remaining_wal;

        let Some(sh) = self.shards.get_mut(&shard) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("shard {shard} is not owned by lane {}", self.lane),
            ));
        };
        let Some(wf) = sh.mdb.prepare_wal_flush() else {
            sh.wal_dirty = false;
            return Ok(());
        };
        let dev_off = sh.base_offset + wf.dev_off;
        let len = wf.data.len() as u64;
        if self.dev.attached() {
            sh.file.write_all_at(&wf.data, dev_off)?;
            sh.file.sync_data()?;
        } else {
            self.dev.write_all_sync(dev_off, &wf.data)?;
        }
        sh.wal_dirty = false;
        sh.wal_bytes_since_cow += len;
        let needs_cow = sh.needs_cow_flush();
        if !self.has_dirty_wal_shards() {
            let retired = std::mem::take(&mut self.retired_pending);
            self.release_retired(retired);
        }
        if needs_cow {
            self.flush_shard_cow_sync(shard)?;
        }
        Ok(())
    }

    fn flush_all_wal_sync(&mut self) -> io::Result<()> {
        let sids = self.shard_ids.clone();
        for sid in sids {
            self.flush_shard_wal_sync(sid)?;
        }
        Ok(())
    }

    fn flush_shard_cow_sync(&mut self, shard: u16) -> io::Result<()> {
        let Some(sh) = self.shards.get_mut(&shard) else {
            return Ok(());
        };
        let Some(CowFlush {
            page_writes,
            manifest_write,
            new_checkpoint_seq,
        }) = sh.mdb.prepare_cow_flush()?
        else {
            return Ok(());
        };
        for (rel_off, bytes) in page_writes {
            let dev_off = sh.base_offset + rel_off;
            if self.dev.attached() {
                sh.file.write_all_at(&bytes, dev_off)?;
            } else {
                self.dev.write_all_sync(dev_off, &bytes)?;
            }
        }
        if self.dev.attached() {
            sh.file.sync_data()?;
            sh.file
                .write_all_at(&manifest_write.1, sh.base_offset + manifest_write.0)?;
            sh.file.sync_data()?;
        } else {
            self.dev.sync()?;
            self.dev
                .write_all_sync(sh.base_offset + manifest_write.0, &manifest_write.1)?;
        }
        sh.mdb.complete_cow_flush(new_checkpoint_seq);
        sh.wal_bytes_since_cow = 0;
        Ok(())
    }

    fn has_dirty_wal_shards(&self) -> bool {
        self.shards.values().any(|sh| sh.wal_dirty) || !self.pending_wal_writes.is_empty()
    }

    fn release_retired(&mut self, retired: RetiredExtents) {
        for blks in retired.block_extents {
            if !blks.is_empty() {
                self.zone_alloc.free_extents(&blks, &mut self.unit_cache);
            }
        }
        if !retired.legacy_units.is_empty() {
            let _ = self.unit_cache.release(retired.legacy_units);
        }
    }

    fn apply_pending_meta_update(&mut self, mu: PendingMetaUpdate) {
        if let Err(e) = self.mdb_put_in_pool(mu.shard, mu.pool_id, mu.chunk_id, &mu.meta) {
            eprintln!(
                "sharded_extent: failed to stage mdb put for shard {} pool {} chunk {:#x}: {e}",
                mu.shard, mu.pool_id, mu.chunk_id
            );
        }
        self.retired_pending.push_legacy(mu.old_legacy);
        self.retired_pending.push_blocks(mu.old_blocks);
        self.dirty = true;
    }

    fn abort_cow_inflight(&mut self) {
        if let Some(cow) = self.cow_inflight.take() {
            if let Some(sh) = self.shards.get_mut(&cow.shard) {
                sh.mdb.abort_cow_flush();
            }
        }
    }

    fn copy_to_aligned_buf(&self, data: &[u8]) -> Arc<AlignedBuf> {
        let mut abuf = if data.len() == 4096 {
            self.buf_pool_4k.acquire(4096)
        } else if data.len() == 65536 {
            self.buf_pool_64k.acquire(65536)
        } else {
            AlignedBuf::uninit(data.len())
        };
        abuf.as_mut_slice()[..data.len()].copy_from_slice(data);
        Arc::new(abuf)
    }

    fn shard_mut(&mut self, shard: u16) -> io::Result<&mut ShardHandle> {
        let lane = self.lane;
        self.shards.get_mut(&shard).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("shard {shard} is not owned by lane {lane}"),
            )
        })
    }

    fn mdb_put_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        meta: &ChunkExtentMeta,
    ) -> io::Result<()> {
        self.shard_mut(shard)?
            .mdb_put_in_pool(pool_id, chunk_id, meta)
    }

    fn mdb_delete_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
    ) -> io::Result<bool> {
        self.shard_mut(shard)?.mdb_delete_in_pool(pool_id, chunk_id)
    }

    /// Submit pending WAL frames for all dirty shards onto the lane's async
    /// `io_uring` ring without dropping unsubmitted frames on error.
    /// Returns the number of WAL write SQEs submitted.
    fn submit_pending_wal_writes(&mut self) -> io::Result<usize> {
        // First prepare any newly dirty shards into the retained queue so
        // frames are never dropped if `submit_write` fails partway through.
        let sids = self.shard_ids.clone();
        for sid in sids {
            let Some(sh) = self.shards.get_mut(&sid) else {
                continue;
            };
            if let Some(wf) = sh.mdb.prepare_wal_flush() {
                let dev_off = sh.base_offset + wf.dev_off;
                let len = wf.data.len();
                let mut abuf = if len == 4096 {
                    self.buf_pool_4k.acquire(4096)
                } else if len == 65536 {
                    self.buf_pool_64k.acquire(65536)
                } else {
                    AlignedBuf::uninit(len)
                };
                abuf.as_mut_slice()[..len].copy_from_slice(&wf.data);
                sh.wal_dirty = true;
                self.pending_wal_writes.push_back(PendingWalWrite {
                    shard: sid,
                    dev_off,
                    buf: Arc::new(abuf),
                    len,
                });
            } else if !self.pending_wal_writes.iter().any(|pw| pw.shard == sid) {
                sh.wal_dirty = false;
            }
        }

        let mut submitted = 0usize;
        while let Some(pw) = self.pending_wal_writes.pop_front() {
            match self
                .dev
                .submit_write(pw.dev_off, Arc::clone(&pw.buf), pw.len)
            {
                Ok(tok) => {
                    self.meta_ops.insert(tok, MetaIoKind::WalWrite);
                    let more_for_shard =
                        self.pending_wal_writes.iter().any(|p| p.shard == pw.shard);
                    if let Some(sh) = self.shards.get_mut(&pw.shard) {
                        sh.wal_bytes_since_cow += pw.len as u64;
                        if !more_for_shard {
                            sh.wal_dirty = false;
                        }
                    }
                    submitted += 1;
                }
                Err(e) => {
                    let sid = pw.shard;
                    self.pending_wal_writes.push_front(pw);
                    if let Some(sh) = self.shards.get_mut(&sid) {
                        sh.wal_dirty = true;
                    }
                    if e.kind() == io::ErrorKind::WouldBlock && submitted > 0 {
                        return Ok(submitted);
                    }
                    return Err(e);
                }
            }
        }
        Ok(submitted)
    }

    /// Start an async CoW B+tree checkpoint flush for `shard` on `io_uring`
    /// if no other CoW flush or sync barrier is currently in flight.
    fn maybe_start_cow_flush(&mut self, shard: u16) -> io::Result<bool> {
        if self.cow_inflight.is_some() || self.sync_inflight {
            return Ok(false);
        }
        let Some(sh) = self.shards.get_mut(&shard) else {
            return Ok(false);
        };
        let Some(CowFlush {
            page_writes,
            manifest_write,
            new_checkpoint_seq,
        }) = sh.mdb.prepare_cow_flush()?
        else {
            return Ok(false);
        };
        let base = sh.base_offset;
        if page_writes.is_empty() {
            let buf = self.copy_to_aligned_buf(&manifest_write.1);
            let tok = match self
                .dev
                .submit_write(base + manifest_write.0, buf, manifest_write.1.len())
            {
                Ok(t) => t,
                Err(e) => {
                    if let Some(sh) = self.shards.get_mut(&shard) {
                        sh.mdb.abort_cow_flush();
                    }
                    return Err(e);
                }
            };
            self.meta_ops
                .insert(tok, MetaIoKind::CowManifestWrite { shard });
            self.cow_inflight = Some(CowInflight {
                shard,
                manifest_write,
                new_checkpoint_seq,
                remaining_page_writes: 0,
                first_err: None,
            });
            return Ok(true);
        }

        let mut remaining = 0usize;
        for (rel_off, bytes) in page_writes {
            let buf = self.copy_to_aligned_buf(&bytes);
            match self.dev.submit_write(base + rel_off, buf, bytes.len()) {
                Ok(tok) => {
                    self.meta_ops.insert(tok, MetaIoKind::CowPageWrite);
                    remaining += 1;
                }
                Err(e) => {
                    if remaining == 0 {
                        if let Some(sh) = self.shards.get_mut(&shard) {
                            sh.mdb.abort_cow_flush();
                        }
                    } else {
                        self.cow_inflight = Some(CowInflight {
                            shard,
                            manifest_write,
                            new_checkpoint_seq,
                            remaining_page_writes: remaining,
                            first_err: Some(clone_io_error(&e)),
                        });
                    }
                    return Err(e);
                }
            }
        }
        self.cow_inflight = Some(CowInflight {
            shard,
            manifest_write,
            new_checkpoint_seq,
            remaining_page_writes: remaining,
            first_err: None,
        });
        Ok(true)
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

    fn shard(&self, shard: u16) -> io::Result<&ShardHandle> {
        self.shards.get(&shard).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("shard {shard} is not owned by lane {}", self.lane),
            )
        })
    }

    /// Create an empty chunk in `shard` (pool 0). Refuses with `StorageFull` if
    /// the shard's metadata allocation exceeds 90% of `shard_meta_len`.
    pub fn create(&mut self, shard: u16, chunk_id: ChunkId) -> io::Result<()> {
        self.create_in_pool(shard, 0, chunk_id)
    }

    /// Create an empty chunk in `(shard, pool_id)`. Refuses with `StorageFull`
    /// if the shard's metadata allocation exceeds 90% of `shard_meta_len`.
    pub fn create_in_pool(&mut self, shard: u16, pool_id: u32, chunk_id: ChunkId) -> io::Result<()> {
        self.shard(shard)?.check_headroom()?;
        if self.index.contains_key(&(shard, pool_id, chunk_id)) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "chunk already exists",
            ));
        }
        let meta = ChunkExtentMeta::default();
        self.mdb_put_in_pool(shard, pool_id, chunk_id, &meta)?;
        if self.flush_policy == FlushPolicy::Fsync {
            self.flush_shard_wal_sync(shard)?;
        } else if matches!(
            self.flush_policy,
            FlushPolicy::Delayed { .. } | FlushPolicy::Durable { .. }
        ) {
            self.dirty = true;
        }
        self.index.insert((shard, pool_id, chunk_id), meta);
        self.tail_cache.remove(&(shard, pool_id, chunk_id));
        Ok(())
    }

    /// Offset-checked sequential append in pool 0 with strict
    /// `data_fsync -> morze-mdb WAL/CoW` durability ordering.
    pub fn append(
        &mut self,
        shard: u16,
        chunk_id: ChunkId,
        offset: u64,
        data: &[u8],
    ) -> io::Result<u64> {
        self.append_in_pool(shard, 0, chunk_id, offset, data)
    }

    /// Offset-checked sequential append in `(shard, pool_id)` with strict
    /// `data_fsync -> morze-mdb WAL/CoW` durability ordering. Refuses with
    /// `StorageFull` when shard metadata headroom is exhausted (`>= 90%`).
    pub fn append_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        offset: u64,
        data: &[u8],
    ) -> io::Result<u64> {
        let mut meta = {
            self.shard(shard)?.check_headroom()?;
            self.index
                .get(&(shard, pool_id, chunk_id))
                .cloned()
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "chunk not found"))?
        };
        if meta.sealed {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "chunk is sealed",
            ));
        }
        if offset != meta.len {
            if !data.is_empty() && offset.checked_add(data.len() as u64) == Some(meta.len) {
                let existing =
                    self.read_range_in_pool(shard, pool_id, chunk_id, offset, data.len())?;
                if existing.as_slice() == data {
                    return Ok(meta.len);
                }
            }
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("offset mismatch: expected {}, got {offset}", meta.len),
            ));
        }
        if data.is_empty() {
            return Ok(meta.len);
        }

        let unit_sz = self.alloc_unit_bytes;
        let mut cursor = 0usize;
        let mut cur_off = offset;
        let mut new_units: Vec<UnitId> = Vec::new();

        let res = (|| -> io::Result<u64> {
            while cursor < data.len() {
                let ext_idx = (cur_off / unit_sz) as usize;
                let in_unit = cur_off % unit_sz;
                if ext_idx >= meta.extents.len() {
                    let unit = self
                        .unit_cache
                        .try_alloc()
                        .ok_or_else(|| io::Error::from_raw_os_error(libc::ENOSPC))?;
                    meta.extents.push(unit);
                    new_units.push(unit);
                }
                let unit = meta.extents[ext_idx];
                let chunk_len = ((unit_sz - in_unit) as usize).min(data.len() - cursor);
                let slice = &data[cursor..cursor + chunk_len];
                let dev_off = self.data_offset + unit as u64 * unit_sz + in_unit;

                if dev_off.is_multiple_of(ALIGN) && (chunk_len as u64).is_multiple_of(ALIGN) {
                    self.sync_write_at(shard, dev_off, slice)?;
                    self.tail_cache.remove(&(shard, pool_id, chunk_id));
                } else {
                    let aligned_start = (dev_off / ALIGN) * ALIGN;
                    let head = (dev_off - aligned_start) as usize;
                    let align_sz = ALIGN as usize;
                    let aligned_len = (head + chunk_len).div_ceil(align_sz) * align_sz;
                    let mut block = vec![0u8; aligned_len];
                    if head > 0 {
                        let cached = self
                            .tail_cache
                            .get(&(shard, pool_id, chunk_id))
                            .filter(|tb| tb.aligned_dev_off == aligned_start);
                        if let Some(tb) = cached {
                            let copy_len = head.min(tb.valid_len);
                            block[..copy_len].copy_from_slice(&tb.data[..copy_len]);
                        } else {
                            self.sync_read_at(shard, &mut block[..align_sz], aligned_start)?;
                        }
                    }
                    block[head..head + chunk_len].copy_from_slice(slice);
                    self.sync_write_at(shard, aligned_start, &block)?;
                    let total_end = head + chunk_len;
                    let tail_rem = total_end % align_sz;
                    if tail_rem == 0 {
                        self.tail_cache.remove(&(shard, pool_id, chunk_id));
                    } else {
                        let last_block_start = total_end - tail_rem;
                        let mut data_blk = [0u8; ALIGN as usize];
                        data_blk[..tail_rem]
                            .copy_from_slice(&block[last_block_start..total_end]);
                        self.tail_cache.insert(
                            (shard, pool_id, chunk_id),
                            TailBlock {
                                aligned_dev_off: aligned_start + last_block_start as u64,
                                valid_len: tail_rem,
                                data: data_blk,
                            },
                        );
                    }
                }

                let mut hasher = crc32fast::Hasher::new_with_initial(meta.crc);
                hasher.update(slice);
                meta.crc = hasher.finalize();

                cur_off += chunk_len as u64;
                meta.len = cur_off;
                cursor += chunk_len;
            }

            self.mdb_put_in_pool(shard, pool_id, chunk_id, &meta)?;
            if self.flush_policy == FlushPolicy::Fsync {
                self.flush_shard_wal_sync(shard)?;
            } else if matches!(
                self.flush_policy,
                FlushPolicy::Delayed { .. } | FlushPolicy::Durable { .. }
            ) {
                self.dirty = true;
            }
            Ok(meta.len)
        })();

        match res {
            Ok(new_len) => {
                self.index.insert((shard, pool_id, chunk_id), meta);
                Ok(new_len)
            }
            Err(e) => {
                if !new_units.is_empty() {
                    let _ = self.unit_cache.release(new_units);
                }
                Err(e)
            }
        }
    }

    /// Return the byte length of a chunk in `pool_id`, if present.
    pub fn chunk_len_in_pool(&self, shard: u16, pool_id: u32, chunk_id: ChunkId) -> Option<u64> {
        self.index.get(&(shard, pool_id, chunk_id)).map(|m| m.len)
    }

    /// O(1) range read across fixed-size extents from the lane-private RAM
    /// index (zero metadata disk I/O on the hot path) in pool 0.
    pub fn read_range(
        &self,
        shard: u16,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> io::Result<Vec<u8>> {
        self.read_range_in_pool(shard, 0, chunk_id, offset, len)
    }

    /// O(1) range read across fixed-size or variable 4 KiB extents from the
    /// lane-private RAM index (zero metadata disk I/O on the hot path). Works
    /// even at `>= 90%` metadata headroom or `ENOSPC`.
    pub fn read_range_in_pool(
        &self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> io::Result<Vec<u8>> {
        let meta = self
            .index
            .get(&(shard, pool_id, chunk_id))
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "chunk not found"))?;
        if offset.saturating_add(len as u64) > meta.len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "read beyond chunk length",
            ));
        }
        let mut out = vec![0u8; len];
        let mut cursor = 0usize;
        let mut cur_off = offset;

        if !meta.block_extents.is_empty() {
            let mut ext_base = 0u64;
            for ext in meta.block_extents.as_slice() {
                if cursor >= len {
                    break;
                }
                let ext_bytes = ext.byte_len();
                let ext_end = ext_base + ext_bytes;
                if cur_off < ext_end {
                    let in_ext = cur_off - ext_base;
                    let chunk_len = ((ext_bytes - in_ext) as usize).min(len - cursor);
                    let dev_off = self.data_offset + ext.byte_offset() + in_ext;
                    self.read_dev_or_staging(shard, &mut out[cursor..cursor + chunk_len], dev_off)?;
                    cur_off += chunk_len as u64;
                    cursor += chunk_len;
                }
                ext_base = ext_end;
            }
            return Ok(out);
        }

        let unit_sz = self.alloc_unit_bytes;
        while cursor < len {
            let ext_idx = (cur_off / unit_sz) as usize;
            let in_unit = cur_off % unit_sz;
            let unit = meta.extents[ext_idx];
            let chunk_len = ((unit_sz - in_unit) as usize).min(len - cursor);
            let dev_off = self.data_offset + unit as u64 * unit_sz + in_unit;

            self.read_dev_or_staging(shard, &mut out[cursor..cursor + chunk_len], dev_off)?;
            cur_off += chunk_len as u64;
            cursor += chunk_len;
        }

        Ok(out)
    }

    fn read_dev_or_staging(&self, shard: u16, dst: &mut [u8], dev_off: u64) -> io::Result<()> {
        if let Some(st) = &self.staging {
            let st_end = st.dev_off + st.len as u64;
            let req_end = dev_off + dst.len() as u64;
            if dev_off >= st.dev_off && req_end <= st_end {
                let rel = (dev_off - st.dev_off) as usize;
                dst.copy_from_slice(&st.buf.as_slice()[rel..rel + dst.len()]);
                return Ok(());
            }
            if dev_off < st_end && req_end > st.dev_off {
                // Partial overlap: read full range from device first, then overlay staged bytes.
                self.sync_read_at(shard, dst, dev_off)?;
                let ov_start = dev_off.max(st.dev_off);
                let ov_end = req_end.min(st_end);
                let dst_rel = (ov_start - dev_off) as usize;
                let st_rel = (ov_start - st.dev_off) as usize;
                let ov_len = (ov_end - ov_start) as usize;
                dst[dst_rel..dst_rel + ov_len]
                    .copy_from_slice(&st.buf.as_slice()[st_rel..st_rel + ov_len]);
                return Ok(());
            }
        }
        self.sync_read_at(shard, dst, dev_off)
    }

    /// Mark a chunk immutable (`data_fsync -> morze-mdb WAL/CoW`) in pool 0.
    pub fn seal(&mut self, shard: u16, chunk_id: ChunkId) -> io::Result<()> {
        self.seal_in_pool(shard, 0, chunk_id)
    }

    fn flush_file_data(&self) -> io::Result<()> {
        if self.dev.attached() {
            if let Some(&sid) = self.shard_ids.first() {
                self.shard(sid)?.file.sync_data()?;
            }
            Ok(())
        } else {
            self.dev.sync()
        }
    }

    fn sync_write_at(&mut self, shard: u16, offset: u64, data: &[u8]) -> io::Result<()> {
        if self.dev.attached() {
            let sh = self.shard(shard)?;
            sh.file.write_all_at(data, offset)?;
            match self.flush_policy {
                FlushPolicy::Fsync => {
                    sh.file.sync_data()?;
                    self.dirty = false;
                    self.last_sync = std::time::Instant::now();
                }
                FlushPolicy::None => {}
                FlushPolicy::Delayed { .. } | FlushPolicy::Durable { .. } => {
                    self.dirty = true;
                }
            }
            Ok(())
        } else {
            match self.flush_policy {
                FlushPolicy::Fsync => {
                    self.dev.write_all_sync(offset, data)?;
                    self.dirty = false;
                    self.last_sync = std::time::Instant::now();
                }
                FlushPolicy::None => {
                    self.shard(shard)?.file.write_all_at(data, offset)?;
                }
                FlushPolicy::Delayed { .. } | FlushPolicy::Durable { .. } => {
                    self.shard(shard)?.file.write_all_at(data, offset)?;
                    self.dirty = true;
                }
            }
            Ok(())
        }
    }

    fn sync_read_at(&self, shard: u16, buf: &mut [u8], offset: u64) -> io::Result<()> {
        if self.dev.attached() {
            self.shard(shard)?.file.read_exact_at(buf, offset)
        } else {
            self.dev.read_exact_at(buf, offset)
        }
    }

    fn sync_data_for(&mut self, shard: u16) -> io::Result<()> {
        match self.flush_policy {
            FlushPolicy::Fsync => {
                if self.dev.attached() {
                    self.shard(shard)?.file.sync_data()?;
                } else {
                    self.dev.sync()?;
                }
                self.dirty = false;
                self.last_sync = std::time::Instant::now();
                Ok(())
            }
            FlushPolicy::None => Ok(()),
            FlushPolicy::Delayed { .. } | FlushPolicy::Durable { .. } => {
                self.dirty = true;
                Ok(())
            }
        }
    }

    /// Mark a chunk immutable (`data_fsync -> WAL flush`). Allowed even when
    /// metadata headroom is at `>= 90%`.
    pub fn seal_in_pool(&mut self, shard: u16, pool_id: u32, chunk_id: ChunkId) -> io::Result<()> {
        let mut meta = self
            .index
            .get(&(shard, pool_id, chunk_id))
            .cloned()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "chunk not found"))?;
        self.sync_data_for(shard)?;
        meta.sealed = true;
        self.mdb_put_in_pool(shard, pool_id, chunk_id, &meta)?;
        if self.flush_policy == FlushPolicy::Fsync {
            self.flush_shard_wal_sync(shard)?;
        } else if matches!(
            self.flush_policy,
            FlushPolicy::Delayed { .. } | FlushPolicy::Durable { .. }
        ) {
            self.dirty = true;
        }
        self.index.insert((shard, pool_id, chunk_id), meta);
        self.tail_cache.remove(&(shard, pool_id, chunk_id));
        Ok(())
    }

    /// Remove a chunk from pool 0 in `mdb` and enqueue async WAL flush on
    /// `io_uring` before releasing freed extents.
    pub fn delete(&mut self, shard: u16, chunk_id: ChunkId) -> io::Result<()> {
        self.delete_in_pool(shard, 0, chunk_id)
    }

    /// Remove a chunk in `(shard, pool_id)` from `mdb` in RAM and enqueue an
    /// async WAL flush onto the lane's `BlockDevice` `io_uring` ring (zero
    /// synchronous `pwrite`/`fsync`/metadata commit on the lane thread). Allowed even
    /// when metadata headroom is at `>= 90%`.
    pub fn delete_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
    ) -> io::Result<()> {
        let removed = self
            .index
            .remove(&(shard, pool_id, chunk_id))
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "chunk not found"))?;
        let _ = self.mdb_delete_in_pool(shard, pool_id, chunk_id)?;
        self.tail_cache.remove(&(shard, pool_id, chunk_id));
        self.wal_records.push(WalRecord::Delete { pool_id, chunk_id });
        // Defer freeing extents/units until the covering delete WAL frame
        // (and sync barrier under Durable/Fsync) completes.
        self.retired_pending.push_blocks(removed.block_extents);
        self.retired_pending.push_legacy(removed.extents);
        self.dirty = true;
        Ok(())
    }

    /// Whole-chunk put helper for `FsBackend`: replaces any existing chunk,
    /// writes payload sequentially (`data_fsync -> morze-mdb WAL/CoW`), and seals it.
    pub fn put_whole(&mut self, shard: u16, chunk_id: ChunkId, data: &[u8]) -> io::Result<()> {
        self.put_whole_in_pool(shard, 0, chunk_id, data)
    }

    /// Whole-chunk put helper in `(shard, pool_id)`: replaces any existing
    /// chunk, writes payload sequentially (`data_fsync -> morze-mdb WAL/CoW`), and
    /// seals it.
    pub fn put_whole_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        data: &[u8],
    ) -> io::Result<()> {
        if self.index.contains_key(&(shard, pool_id, chunk_id)) {
            self.delete_in_pool(shard, pool_id, chunk_id)?;
        }
        self.create_in_pool(shard, pool_id, chunk_id)?;
        if !data.is_empty() {
            self.append_in_pool(shard, pool_id, chunk_id, 0, data)?;
        }
        self.seal_in_pool(shard, pool_id, chunk_id)
    }

    /// Whole-chunk read helper for `FsBackend` (uses the lane-private RAM
    /// index with zero metadata disk I/O on the hot path).
    pub fn get_whole(&self, shard: u16, chunk_id: ChunkId) -> io::Result<Option<Vec<u8>>> {
        let len = match self.index.get(&(shard, 0, chunk_id)) {
            Some(m) => m.len as usize,
            None => return Ok(None),
        };
        if len == 0 {
            return Ok(Some(Vec::new()));
        }
        self.read_range_in_pool(shard, 0, chunk_id, 0, len).map(Some)
    }

    /// List chunk ids in `pool_id` across this lane's owned shards, starting
    /// at `>= cursor`, sorted ascending and capped at `limit`.
    pub fn list_pool_chunks(&self, pool_id: u32, cursor: ChunkId, limit: usize) -> Vec<ChunkId> {
        let mut ids: Vec<ChunkId> = self
            .index
            .keys()
            .filter(|(_, p, cid)| *p == pool_id && *cid >= cursor)
            .map(|(_, _, cid)| *cid)
            .collect();
        ids.sort_unstable();
        ids.truncate(limit);
        ids
    }

    /// List all chunk ids currently live in pool 0 across this lane's owned shards.
    pub fn list_all(&self) -> Vec<ChunkId> {
        let mut ids: Vec<ChunkId> = self
            .index
            .keys()
            .filter(|(_, p, _)| *p == 0)
            .map(|(_, _, cid)| *cid)
            .collect();
        ids.sort_unstable();
        ids
    }

    /// Frame any pending legacy `wal_records` into `self.wal_buf`.
    fn drain_legacy_wal_records(&mut self) {
        if !self.wal_records.is_empty() {
            self.wal_seq = self.wal_seq.wrapping_add(1);
            self.wal_buf.clear();
            let _ = wal::encode_wal_batch(self.wal_seq, &self.wal_records, &mut self.wal_buf);
            self.wal_records.clear();
        }
    }

    fn alloc_synth_token(&mut self) -> u64 {
        let tok = SYNTHETIC_TOKEN_BIT | self.next_synth_token;
        self.next_synth_token = self.next_synth_token.wrapping_add(1);
        tok
    }

    /// Build aligned `(dev_off, Arc<AlignedBuf>, aligned_len)` write segments
    /// for appending `data` at `offset` into `meta`, using `tail_cache` to
    /// avoid synchronous `pread` RMW on sub-4 KiB appends.
    #[allow(clippy::type_complexity)]
    fn prepare_append_segments(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        offset: u64,
        data: &[u8],
        meta: &mut ChunkExtentMeta,
    ) -> io::Result<(Vec<(u64, Arc<AlignedBuf>, usize)>, Vec<UnitId>)> {
        let unit_sz = self.alloc_unit_bytes;
        let align_sz = ALIGN as usize;
        let mut cursor = 0usize;
        let mut cur_off = offset;
        let mut new_units: Vec<UnitId> = Vec::new();
        let mut segments: Vec<(u64, Arc<AlignedBuf>, usize)> = Vec::new();
        let key = (shard, pool_id, chunk_id);

        while cursor < data.len() {
            let ext_idx = (cur_off / unit_sz) as usize;
            let in_unit = cur_off % unit_sz;
            if ext_idx >= meta.extents.len() {
                let unit = match self.unit_cache.try_alloc() {
                    Some(u) => u,
                    None => {
                        if !new_units.is_empty() {
                            let _ = self.unit_cache.release(new_units);
                        }
                        return Err(io::Error::from_raw_os_error(libc::ENOSPC));
                    }
                };
                meta.extents.push(unit);
                new_units.push(unit);
            }
            let unit = meta.extents[ext_idx];
            let chunk_len = ((unit_sz - in_unit) as usize).min(data.len() - cursor);
            let slice = &data[cursor..cursor + chunk_len];
            let dev_off = self.data_offset + unit as u64 * unit_sz + in_unit;

            let aligned_start = (dev_off / ALIGN) * ALIGN;
            let head = (dev_off - aligned_start) as usize;
            let total_end = head + chunk_len;
            let aligned_len = total_end.div_ceil(align_sz) * align_sz;

            let mut abuf = if aligned_len == 4096 {
                self.buf_pool_4k.acquire(4096)
            } else if aligned_len == 65536 {
                self.buf_pool_64k.acquire(65536)
            } else if head == 0 && total_end == aligned_len {
                AlignedBuf::uninit(aligned_len)
            } else {
                AlignedBuf::zeroed(aligned_len)
            };
            if !(head == 0 && total_end == aligned_len)
                && (aligned_len == 4096 || aligned_len == 65536)
            {
                abuf.as_mut_slice()[..head].fill(0);
                abuf.as_mut_slice()[total_end..aligned_len].fill(0);
            }

            if head > 0 {
                let cached = self
                    .tail_cache
                    .get(&key)
                    .filter(|tb| tb.aligned_dev_off == aligned_start);
                if let Some(tb) = cached {
                    let copy_len = head.min(tb.valid_len);
                    abuf.as_mut_slice()[..copy_len].copy_from_slice(&tb.data[..copy_len]);
                } else {
                    if let Err(e) =
                        self.sync_read_at(shard, &mut abuf.as_mut_slice()[..align_sz], aligned_start)
                    {
                        if !new_units.is_empty() {
                            let _ = self.unit_cache.release(new_units);
                        }
                        return Err(e);
                    }
                }
            }

            abuf.as_mut_slice()[head..total_end].copy_from_slice(slice);

            let tail_rem = total_end % align_sz;
            if tail_rem == 0 {
                self.tail_cache.remove(&key);
            } else {
                let last_block_start = total_end - tail_rem;
                let mut data_blk = [0u8; ALIGN as usize];
                data_blk[..tail_rem]
                    .copy_from_slice(&abuf.as_slice()[last_block_start..total_end]);
                self.tail_cache.insert(
                    key,
                    TailBlock {
                        aligned_dev_off: aligned_start + last_block_start as u64,
                        valid_len: tail_rem,
                        data: data_blk,
                    },
                );
            }

            let mut hasher = crc32fast::Hasher::new_with_initial(meta.crc);
            hasher.update(slice);
            meta.crc = hasher.finalize();

            cur_off += chunk_len as u64;
            meta.len = cur_off;
            cursor += chunk_len;
            segments.push((aligned_start, Arc::new(abuf), aligned_len));
        }

        Ok((segments, new_units))
    }

    /// Submit one or more aligned write segments to `BlockDevice` and record
    /// the op in `inflight_writes` / `dev_to_op`. Newly allocated extents/units
    /// are attached to `PendingWrite` on partial submit failure so they are
    /// freed only after all already-submitted SQEs drain.
    fn submit_write_segments(
        &mut self,
        segments: Vec<(u64, Arc<AlignedBuf>, usize)>,
        new_len: u64,
        owned_blocks: ExtentList,
        owned_units: Vec<UnitId>,
        meta_update: Option<PendingMetaUpdate>,
    ) -> io::Result<u64> {
        let mut op_token: Option<u64> = None;
        let mut aligned_bytes = 0u64;
        let mut submitted_tokens: Vec<u64> = Vec::with_capacity(segments.len());

        for (dev_off, buf, aligned_len) in segments {
            match self.dev.submit_write(dev_off, buf, aligned_len) {
                Ok(dev_tok) => {
                    let ot = *op_token.get_or_insert(dev_tok);
                    self.dev_to_op.insert(dev_tok, ot);
                    submitted_tokens.push(dev_tok);
                    aligned_bytes += aligned_len as u64;
                }
                Err(e) => {
                    if let Some(ot) = op_token {
                        // Already-submitted SQEs will still produce CQEs; track
                        // owned extents/units so they are freed only once
                        // `remaining_sqes == 0`.
                        self.inflight_writes.insert(
                            ot,
                            PendingWrite {
                                new_len,
                                aligned_bytes,
                                remaining_sqes: submitted_tokens.len(),
                                first_err: Some(clone_io_error(&e)),
                                owned_blocks,
                                owned_units,
                                meta_update: None,
                                extra_ops: Vec::new(),
                            },
                        );
                    } else {
                        if !owned_blocks.is_empty() {
                            self.zone_alloc
                                .free_extents(&owned_blocks, &mut self.unit_cache);
                        }
                        if !owned_units.is_empty() {
                            let _ = self.unit_cache.release(owned_units);
                        }
                    }
                    return Err(e);
                }
            }
        }

        let ot = op_token.expect("submit_write_segments called with empty segments");
        self.inflight_writes.insert(
            ot,
            PendingWrite {
                new_len,
                aligned_bytes,
                remaining_sqes: submitted_tokens.len(),
                first_err: None,
                owned_blocks,
                owned_units,
                meta_update,
                extra_ops: Vec::new(),
            },
        );
        Ok(ot)
    }

    /// Close and submit the open 2 MiB coalesced staging buffer as a single
    /// sequential `io_uring` `Write` SQE.
    pub fn flush_staging(&mut self) -> io::Result<()> {
        let Some(batch) = self.staging.take() else {
            return Ok(());
        };
        if batch.ops.is_empty() || batch.len == 0 {
            return Ok(());
        }
        let dev_off = batch.dev_off;
        let len = batch.len;
        let buf = Arc::new(batch.buf);
        match self.dev.submit_write(dev_off, Arc::clone(&buf), len) {
            Ok(dev_tok) => {
                let mut iter = batch.ops.into_iter();
                let first = iter.next().expect("non-empty staging batch");
                let extra_ops: Vec<StagingOp> = iter.collect();
                self.dev_to_op.insert(dev_tok, first.token);
                self.inflight_writes.insert(
                    first.token,
                    PendingWrite {
                        new_len: first.new_len,
                        aligned_bytes: len as u64,
                        remaining_sqes: 1,
                        first_err: None,
                        owned_blocks: ExtentList::Empty,
                        owned_units: Vec::new(),
                        meta_update: first.meta_update,
                        extra_ops,
                    },
                );
                Ok(())
            }
            Err(e) => {
                // Restore the staging batch so in-flight tickets are never orphaned.
                let buf = Arc::try_unwrap(buf).ok().expect("unique staging buf");
                self.staging = Some(StagingBatch {
                    dev_off,
                    len,
                    buf,
                    ops: batch.ops,
                });
                if e.kind() == io::ErrorKind::WouldBlock {
                    Ok(())
                } else {
                    Err(e)
                }
            }
        }
    }

    /// Pick a sealed `Packed` zone on `shard` whose live ratio is strictly
    /// below `max_live_pct` for background straggler evacuation GC.
    pub fn gc_packed_candidate(&self, shard: u16, max_live_pct: u32) -> Option<UnitId> {
        self.zone_alloc.gc_candidate(shard, max_live_pct)
    }

    /// Replay a framed `MZWL` WAL buffer into the in-memory index and zone
    /// allocator starting from `min_seq`.
    pub fn replay_wal_buf(&mut self, buf: &[u8], min_seq: u64) -> io::Result<(u64, usize)> {
        let (last_seq, records, consumed) = wal::replay_wal_region(buf, min_seq)?;
        self.wal_seq = self.wal_seq.max(last_seq);
        let zone_blocks = self.zone_alloc.zone_blocks();
        for rec in records {
            match rec {
                WalRecord::Put {
                    pool_id,
                    chunk_id,
                    len,
                    sealed,
                    crc,
                    extents,
                } => {
                    let shard = self.shard_ids.first().copied().unwrap_or(0);
                    let meta = ChunkExtentMeta {
                        len,
                        sealed,
                        crc,
                        extents: Vec::new(),
                        block_extents: extents,
                    };
                    self.index.insert((shard, pool_id, chunk_id), meta.clone());
                    let _ = self.mdb_put_in_pool(shard, pool_id, chunk_id, &meta);
                }
                WalRecord::Delete { pool_id, chunk_id } => {
                    let shard = self.shard_ids.first().copied().unwrap_or(0);
                    if let Some(old) = self.index.remove(&(shard, pool_id, chunk_id)) {
                        if !old.block_extents.is_empty() {
                            self.zone_alloc
                                .free_extents(&old.block_extents, &mut self.unit_cache);
                        }
                    }
                    let _ = self.mdb_delete_in_pool(shard, pool_id, chunk_id);
                }
                WalRecord::ZoneOwner {
                    unit_id,
                    owner_shard,
                    kind,
                    sealed,
                } => {
                    let bitmap = (kind == ZoneKind::FreeExtent)
                        .then(|| HierarchicalBitmap::new_all_free(zone_blocks));
                    self.zone_alloc.restore_zone(ZoneState {
                        unit_id,
                        owner_shard,
                        kind,
                        cursor_blocks: 0,
                        live_blocks: 0,
                        sealed,
                        bitmap,
                    });
                }
            }
        }
        Ok((last_seq, consumed))
    }

    fn resolve_single_dev_off(
        &self,
        meta: &ChunkExtentMeta,
        offset: u64,
        len: usize,
    ) -> io::Result<u64> {
        if !meta.block_extents.is_empty() {
            let mut ext_base = 0u64;
            for ext in meta.block_extents.as_slice() {
                let ext_bytes = ext.byte_len();
                let ext_end = ext_base + ext_bytes;
                if offset < ext_end {
                    let in_ext = offset - ext_base;
                    if in_ext + len as u64 > ext_bytes {
                        return Err(io::Error::new(
                            io::ErrorKind::Unsupported,
                            "cross-extent async read_range not yet supported",
                        ));
                    }
                    return Ok(self.data_offset + ext.byte_offset() + in_ext);
                }
                ext_base = ext_end;
            }
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "read beyond extent list",
            ));
        }
        let unit_sz = self.alloc_unit_bytes;
        let in_unit = offset % unit_sz;
        if in_unit + len as u64 > unit_sz {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "cross-unit async read_range not yet supported",
            ));
        }
        let unit = meta.extents[(offset / unit_sz) as usize];
        Ok(self.data_offset + unit as u64 * unit_sz + in_unit)
    }

    /// Submit an async aligned read for a single-extent/single-unit range in
    /// `pool_id` using `submit_read_auto` (zero metadata disk I/O on the hot path).
    pub fn submit_read_range_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> io::Result<Option<u64>> {
        let meta = match self.index.get(&(shard, pool_id, chunk_id)) {
            Some(m) => m,
            None => return Ok(None),
        };
        if offset.saturating_add(len as u64) > meta.len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "read beyond chunk length",
            ));
        }
        let dev_off = self.resolve_single_dev_off(meta, offset, len)?;
        if !dev_off.is_multiple_of(ALIGN) || !len.is_multiple_of(ALIGN as usize) {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "unaligned O_DIRECT read",
            ));
        }
        if let Some(st) = &self.staging {
            let st_end = st.dev_off + st.len as u64;
            let req_end = dev_off + len as u64;
            if dev_off < st_end && req_end > st.dev_off {
                self.flush_staging()?;
                if let Some(st) = &self.staging {
                    let st_end = st.dev_off + st.len as u64;
                    if dev_off < st_end && req_end > st.dev_off {
                        return Err(io::Error::from(io::ErrorKind::WouldBlock));
                    }
                }
            }
        }
        self.dev
            .submit_read_auto(dev_off, len, None)
            .map(Some)
            .map_err(|(e, _)| e)
    }

    /// Async gather whole-chunk put in `(shard, pool_id)` with fused
    /// single-pass copy + CRC32 directly into the 2 MiB coalesced staging
    /// buffer (for `<= 64 KiB` writes via `ZoneKind::Packed`) or a pooled
    /// aligned buffer (for larger writes via `ZoneKind::FreeExtent`).
    pub fn submit_put_gather_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        segments: &[bytes::Bytes],
    ) -> io::Result<ExtentSubmit> {
        self.shard(shard)?.check_headroom()?;
        let data_len: usize = segments.iter().map(|s| s.len()).sum();
        let key = (shard, pool_id, chunk_id);
        let old_legacy = self.index.get(&key).map(|m| m.extents.clone());
        let old_blocks = self.index.get(&key).map(|m| m.block_extents.clone());
        self.tail_cache.remove(&key);

        if data_len == 0 {
            let meta = ChunkExtentMeta {
                len: 0,
                sealed: true,
                crc: 0,
                extents: Vec::new(),
                block_extents: ExtentList::Empty,
            };
            self.index.insert(key, meta.clone());
            self.mdb_put_in_pool(shard, pool_id, chunk_id, &meta)?;
            self.wal_records.push(WalRecord::Put {
                pool_id,
                chunk_id,
                len: 0,
                sealed: true,
                crc: 0,
                extents: ExtentList::Empty,
            });
            if let Some(ext) = old_legacy {
                self.retired_pending.push_legacy(ext);
            }
            if let Some(blks) = old_blocks {
                self.retired_pending.push_blocks(blks);
            }
            if matches!(
                self.flush_policy,
                FlushPolicy::Delayed { .. } | FlushPolicy::Durable { .. } | FlushPolicy::Fsync
            ) {
                self.dirty = true;
            }
            return Ok(match self.flush_policy {
                FlushPolicy::Fsync | FlushPolicy::Durable { .. } => {
                    let tok = self.alloc_synth_token();
                    self.awaiting_sync.push(AwaitingSyncOp {
                        token: tok,
                        new_len: 0,
                    });
                    ExtentSubmit::Pending(tok)
                }
                FlushPolicy::None | FlushPolicy::Delayed { .. } => ExtentSubmit::Done(Ok(0)),
            });
        }

        let align_sz = ALIGN as usize;
        let aligned_len = data_len.div_ceil(align_sz) * align_sz;
        let want_blocks = (aligned_len / align_sz) as u32;
        let zone_blocks = self.zone_alloc.zone_blocks();

        // Small write path: ZoneKind::Packed + 2 MiB coalesced staging buffer.
        if aligned_len <= PACKED_THRESHOLD_BYTES && want_blocks <= zone_blocks {
            let ext = self
                .zone_alloc
                .alloc_packed(shard, want_blocks, &mut self.unit_cache)?;
            let dev_off = self.data_offset + ext.byte_offset();
            let uid = self.zone_alloc.unit_of_block(ext.offset_blocks);
            self.wal_records.push(WalRecord::ZoneOwner {
                unit_id: uid,
                owner_shard: shard,
                kind: ZoneKind::Packed,
                sealed: false,
            });

            // Flush existing staging if non-contiguous or insufficient capacity.
            let need_flush = match &self.staging {
                Some(st) => {
                    st.dev_off + st.len as u64 != dev_off || st.len + aligned_len > STAGING_BUF_BYTES
                }
                None => false,
            };
            if need_flush {
                if let Err(e) = self.flush_staging() {
                    let mut roll = ExtentList::Empty;
                    roll.push(ext);
                    self.zone_alloc.free_extents(&roll, &mut self.unit_cache);
                    return Err(e);
                }
                if self.staging.is_some() {
                    let mut roll = ExtentList::Empty;
                    roll.push(ext);
                    self.zone_alloc.free_extents(&roll, &mut self.unit_cache);
                    return Err(io::Error::from(io::ErrorKind::WouldBlock));
                }
            }

            if self.staging.is_none() {
                self.staging = Some(StagingBatch {
                    dev_off,
                    len: 0,
                    buf: self.buf_pool_2m.acquire(STAGING_BUF_BYTES),
                    ops: Vec::with_capacity(32),
                });
            }

            let op_token = self.alloc_synth_token();
            let st = self.staging.as_mut().unwrap();
            let dst_start = st.len;
            let dst_slice = &mut st.buf.as_mut_slice()[dst_start..dst_start + aligned_len];
            let mut hasher = crc32fast::Hasher::new();
            let mut pos = 0usize;
            for seg in segments {
                let s = seg.as_ref();
                if s.is_empty() {
                    continue;
                }
                hasher.update(s);
                dst_slice[pos..pos + s.len()].copy_from_slice(s);
                pos += s.len();
            }
            if aligned_len > data_len {
                dst_slice[data_len..aligned_len].fill(0);
            }
            let crc = hasher.finalize();
            let mut block_extents = ExtentList::Empty;
            block_extents.push(ext);
            let meta = ChunkExtentMeta {
                len: data_len as u64,
                sealed: true,
                crc,
                extents: Vec::new(),
                block_extents: block_extents.clone(),
            };
            st.len += aligned_len;
            st.ops.push(StagingOp {
                token: op_token,
                new_len: data_len as u64,
                meta_update: Some(PendingMetaUpdate {
                    shard,
                    pool_id,
                    chunk_id,
                    meta: meta.clone(),
                    old_legacy: old_legacy.unwrap_or_default(),
                    old_blocks: old_blocks.unwrap_or_default(),
                }),
            });

            self.index.insert(key, meta);
            self.wal_records.push(WalRecord::Put {
                pool_id,
                chunk_id,
                len: data_len as u64,
                sealed: true,
                crc,
                extents: block_extents,
            });
            self.dirty = true;
            return Ok(ExtentSubmit::Pending(op_token));
        }

        // Large write path: ZoneKind::FreeExtent 2-level bitmap allocator.
        let min_ext = (256 * 1024 / align_sz).max(1) as u32;
        let block_extents =
            self.zone_alloc
                .allocate(shard, want_blocks, min_ext, &mut self.unit_cache)?;
        let mut hasher = crc32fast::Hasher::new();
        let mut write_segs: Vec<(u64, Arc<AlignedBuf>, usize)> =
            Vec::with_capacity(block_extents.len());
        let mut seg_idx = 0usize;
        let mut seg_off = 0usize;
        let mut bytes_written = 0usize;

        for ext in block_extents.as_slice() {
            let ext_aligned_len = ext.byte_len() as usize;
            let mut abuf = if ext_aligned_len == 4096 {
                self.buf_pool_4k.acquire(4096)
            } else if ext_aligned_len == 65536 {
                self.buf_pool_64k.acquire(65536)
            } else {
                AlignedBuf::uninit(ext_aligned_len)
            };
            let dst = abuf.as_mut_slice();
            let mut filled = 0usize;
            while filled < ext_aligned_len && seg_idx < segments.len() {
                let s = segments[seg_idx].as_ref();
                if seg_off >= s.len() {
                    seg_idx += 1;
                    seg_off = 0;
                    continue;
                }
                let take = (s.len() - seg_off).min(ext_aligned_len - filled);
                let chunk = &s[seg_off..seg_off + take];
                hasher.update(chunk);
                dst[filled..filled + take].copy_from_slice(chunk);
                filled += take;
                seg_off += take;
                bytes_written += take;
            }
            if filled < ext_aligned_len {
                dst[filled..ext_aligned_len].fill(0);
            }
            write_segs.push((self.data_offset + ext.byte_offset(), Arc::new(abuf), ext_aligned_len));
        }
        debug_assert_eq!(bytes_written, data_len);
        let crc = hasher.finalize();

        let meta = ChunkExtentMeta {
            len: data_len as u64,
            sealed: true,
            crc,
            extents: Vec::new(),
            block_extents: block_extents.clone(),
        };
        let meta_update = PendingMetaUpdate {
            shard,
            pool_id,
            chunk_id,
            meta: meta.clone(),
            old_legacy: old_legacy.unwrap_or_default(),
            old_blocks: old_blocks.unwrap_or_default(),
        };
        let op_token = self.submit_write_segments(
            write_segs,
            data_len as u64,
            block_extents.clone(),
            Vec::new(),
            Some(meta_update),
        )?;

        self.index.insert(key, meta);
        self.wal_records.push(WalRecord::Put {
            pool_id,
            chunk_id,
            len: data_len as u64,
            sealed: true,
            crc,
            extents: block_extents,
        });
        self.dirty = true;
        Ok(ExtentSubmit::Pending(op_token))
    }

    /// Async whole-chunk put in `(shard, pool_id)`. Replaces any existing
    /// chunk, submits aligned payload writes via `io_uring`, marks sealed, and
    /// queues metadata in `dirty_meta` for batched commit.
    pub fn submit_put_whole_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        data: &[u8],
    ) -> io::Result<ExtentSubmit> {
        self.shard(shard)?.check_headroom()?;
        let data_len = data.len();
        let align_sz = ALIGN as usize;
        let aligned_len = data_len.div_ceil(align_sz) * align_sz;
        let zone_blocks = self.zone_alloc.zone_blocks();
        let want_blocks = (aligned_len / align_sz) as u32;

        // Small write path: coalesce directly into the 2 MiB staging buffer.
        if data_len > 0 && aligned_len <= PACKED_THRESHOLD_BYTES && want_blocks <= zone_blocks {
            let key = (shard, pool_id, chunk_id);
            let old_legacy = self.index.get(&key).map(|m| m.extents.clone());
            let old_blocks = self.index.get(&key).map(|m| m.block_extents.clone());
            self.tail_cache.remove(&key);

            let ext = self
                .zone_alloc
                .alloc_packed(shard, want_blocks, &mut self.unit_cache)?;
            let dev_off = self.data_offset + ext.byte_offset();
            let uid = self.zone_alloc.unit_of_block(ext.offset_blocks);
            self.wal_records.push(WalRecord::ZoneOwner {
                unit_id: uid,
                owner_shard: shard,
                kind: ZoneKind::Packed,
                sealed: false,
            });

            let need_flush = match &self.staging {
                Some(st) => {
                    st.dev_off + st.len as u64 != dev_off || st.len + aligned_len > STAGING_BUF_BYTES
                }
                None => false,
            };
            if need_flush {
                if let Err(e) = self.flush_staging() {
                    let mut roll = ExtentList::Empty;
                    roll.push(ext);
                    self.zone_alloc.free_extents(&roll, &mut self.unit_cache);
                    return Err(e);
                }
                if self.staging.is_some() {
                    let mut roll = ExtentList::Empty;
                    roll.push(ext);
                    self.zone_alloc.free_extents(&roll, &mut self.unit_cache);
                    return Err(io::Error::from(io::ErrorKind::WouldBlock));
                }
            }
            if self.staging.is_none() {
                self.staging = Some(StagingBatch {
                    dev_off,
                    len: 0,
                    buf: self.buf_pool_2m.acquire(STAGING_BUF_BYTES),
                    ops: Vec::with_capacity(32),
                });
            }

            let op_token = self.alloc_synth_token();
            let st = self.staging.as_mut().unwrap();
            let dst_start = st.len;
            let dst_slice = &mut st.buf.as_mut_slice()[dst_start..dst_start + aligned_len];
            let crc = crc32fast::hash(data);
            dst_slice[..data_len].copy_from_slice(data);
            if aligned_len > data_len {
                dst_slice[data_len..aligned_len].fill(0);
            }
            let mut block_extents = ExtentList::Empty;
            block_extents.push(ext);
            let meta = ChunkExtentMeta {
                len: data_len as u64,
                sealed: true,
                crc,
                extents: Vec::new(),
                block_extents: block_extents.clone(),
            };
            st.len += aligned_len;
            st.ops.push(StagingOp {
                token: op_token,
                new_len: data_len as u64,
                meta_update: Some(PendingMetaUpdate {
                    shard,
                    pool_id,
                    chunk_id,
                    meta: meta.clone(),
                    old_legacy: old_legacy.unwrap_or_default(),
                    old_blocks: old_blocks.unwrap_or_default(),
                }),
            });

            self.index.insert(key, meta);
            self.wal_records.push(WalRecord::Put {
                pool_id,
                chunk_id,
                len: data_len as u64,
                sealed: true,
                crc,
                extents: block_extents,
            });
            self.dirty = true;
            return Ok(ExtentSubmit::Pending(op_token));
        }

        let key = (shard, pool_id, chunk_id);
        let old_extents = self.index.get(&key).map(|m| m.extents.clone());
        let old_blocks = self.index.get(&key).map(|m| m.block_extents.clone());
        self.tail_cache.remove(&key);

        let mut meta = ChunkExtentMeta::default();
        if data.is_empty() {
            meta.sealed = true;
            self.index.insert(key, meta.clone());
            self.mdb_put_in_pool(shard, pool_id, chunk_id, &meta)?;
            self.wal_records.push(WalRecord::Put {
                pool_id,
                chunk_id,
                len: 0,
                sealed: true,
                crc: 0,
                extents: ExtentList::Empty,
            });
            if let Some(ext) = old_extents {
                self.retired_pending.push_legacy(ext);
            }
            if let Some(blks) = old_blocks {
                self.retired_pending.push_blocks(blks);
            }
            if matches!(
                self.flush_policy,
                FlushPolicy::Delayed { .. } | FlushPolicy::Durable { .. } | FlushPolicy::Fsync
            ) {
                self.dirty = true;
            }
            return Ok(match self.flush_policy {
                FlushPolicy::Fsync | FlushPolicy::Durable { .. } => {
                    let tok = self.alloc_synth_token();
                    self.awaiting_sync.push(AwaitingSyncOp {
                        token: tok,
                        new_len: 0,
                    });
                    ExtentSubmit::Pending(tok)
                }
                FlushPolicy::None | FlushPolicy::Delayed { .. } => ExtentSubmit::Done(Ok(0)),
            });
        }

        let (segments, new_units) =
            self.prepare_append_segments(shard, pool_id, chunk_id, 0, data, &mut meta)?;
        meta.sealed = true;
        self.tail_cache.remove(&key);
        let new_len = meta.len;
        let meta_update = PendingMetaUpdate {
            shard,
            pool_id,
            chunk_id,
            meta: meta.clone(),
            old_legacy: old_extents.unwrap_or_default(),
            old_blocks: old_blocks.unwrap_or_default(),
        };
        let op_token = self.submit_write_segments(
            segments,
            new_len,
            ExtentList::Empty,
            new_units,
            Some(meta_update),
        )?;

        self.index.insert(key, meta);
        self.dirty = true;
        Ok(ExtentSubmit::Pending(op_token))
    }

    /// Async offset-checked sequential append in `(shard, pool_id)`. Uses
    /// `tail_cache` for sub-4 KiB appends and queues metadata in `dirty_meta`
    /// for batched commit.
    pub fn submit_append_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        offset: u64,
        data: &[u8],
    ) -> io::Result<ExtentSubmit> {
        self.shard(shard)?.check_headroom()?;
        let key = (shard, pool_id, chunk_id);
        let mut meta = self
            .index
            .get(&key)
            .cloned()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "chunk not found"))?;
        if meta.sealed {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "chunk is sealed",
            ));
        }
        if offset != meta.len {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("offset mismatch: expected {}, got {offset}", meta.len),
            ));
        }
        if data.is_empty() {
            return Ok(ExtentSubmit::Done(Ok(meta.len)));
        }

        let (segments, new_units) =
            self.prepare_append_segments(shard, pool_id, chunk_id, offset, data, &mut meta)?;
        let new_len = meta.len;
        let meta_update = PendingMetaUpdate {
            shard,
            pool_id,
            chunk_id,
            meta: meta.clone(),
            old_legacy: Vec::new(),
            old_blocks: ExtentList::Empty,
        };
        let op_token = self.submit_write_segments(
            segments,
            new_len,
            ExtentList::Empty,
            new_units,
            Some(meta_update),
        )?;

        self.index.insert(key, meta);
        self.dirty = true;
        Ok(ExtentSubmit::Pending(op_token))
    }

    /// Async seal in `(shard, pool_id)`. Evicts `tail_cache`, marks `sealed`,
    /// queues metadata in `dirty_meta`. Under `Fsync`/`Durable`, parks the
    /// completion until the next `IORING_OP_FSYNC` completes.
    pub fn submit_seal_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
    ) -> io::Result<ExtentSubmit> {
        let key = (shard, pool_id, chunk_id);
        let mut meta = self
            .index
            .get(&key)
            .cloned()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "chunk not found"))?;
        let new_len = meta.len;
        meta.sealed = true;
        self.tail_cache.remove(&key);
        self.index.insert(key, meta.clone());
        self.mdb_put_in_pool(shard, pool_id, chunk_id, &meta)?;
        self.dirty = true;

        Ok(match self.flush_policy {
            FlushPolicy::Fsync | FlushPolicy::Durable { .. } => {
                let tok = self.alloc_synth_token();
                self.awaiting_sync.push(AwaitingSyncOp {
                    token: tok,
                    new_len,
                });
                ExtentSubmit::Pending(tok)
            }
            FlushPolicy::None | FlushPolicy::Delayed { .. } => ExtentSubmit::Done(Ok(new_len)),
        })
    }

    /// Group-commit flush driver for async operations.
    ///
    /// - Under `FlushPolicy::Durable { commit_ms }` / `FlushPolicy::Fsync`:
    ///   submits `PreWalDataSync` (`IORING_OP_FSYNC`), which upon completion
    ///   submits async `MZWL` WAL writes via `io_uring`, followed by
    ///   `PostWalSync` (`IORING_OP_FSYNC`) before releasing ACKs.
    /// - Under `FlushPolicy::None`: submits async `MZWL` WAL writes directly
    ///   via `io_uring` (zero `fsync`, zero blocking syscalls).
    /// - Under `FlushPolicy::Delayed`: submits async `MZWL` WAL writes and
    ///   periodically issues `DelayedDataSync`.
    /// - When any shard's WAL approaches capacity (`>= wal_len / 2`), kicks
    ///   off an async CoW B+tree checkpoint flush on `io_uring`.
    pub fn flush_async(&mut self) -> io::Result<()> {
        if self.staging.is_some() {
            match self.flush_staging() {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(e) => return Err(e),
            }
        }
        if self.sync_inflight || self.wal_batch.is_some() {
            return Ok(());
        }

        match self.flush_policy {
            FlushPolicy::None => {
                if self.has_dirty_wal_shards() {
                    self.drain_legacy_wal_records();
                    let count = self.submit_pending_wal_writes()?;
                    if count > 0 {
                        let covered_retired = std::mem::take(&mut self.retired_pending);
                        self.wal_batch = Some(WalBatchInflight {
                            remaining_writes: count,
                            covered_ops: Vec::new(),
                            covered_bytes: 0,
                            covered_retired,
                            need_post_sync: false,
                            first_err: None,
                        });
                    } else if !self.retired_pending.is_empty() && !self.has_dirty_wal_shards() {
                        let retired = std::mem::take(&mut self.retired_pending);
                        self.release_retired(retired);
                    }
                    self.last_sync = std::time::Instant::now();
                } else if !self.retired_pending.is_empty() {
                    let retired = std::mem::take(&mut self.retired_pending);
                    self.release_retired(retired);
                }
                if self.cow_inflight.is_none() {
                    let candidate = self
                        .shard_ids
                        .iter()
                        .copied()
                        .find(|&sid| self.shards.get(&sid).is_some_and(|sh| sh.needs_cow_flush()));
                    if let Some(sid) = candidate {
                        let _ = self.maybe_start_cow_flush(sid)?;
                    }
                }
                return Ok(());
            }
            FlushPolicy::Delayed { max_ms } => {
                if self.has_dirty_wal_shards() {
                    self.drain_legacy_wal_records();
                    let count = self.submit_pending_wal_writes()?;
                    if count > 0 {
                        let covered_retired = std::mem::take(&mut self.retired_pending);
                        self.wal_batch = Some(WalBatchInflight {
                            remaining_writes: count,
                            covered_ops: Vec::new(),
                            covered_bytes: 0,
                            covered_retired,
                            need_post_sync: false,
                            first_err: None,
                        });
                    } else if !self.retired_pending.is_empty() && !self.has_dirty_wal_shards() {
                        let retired = std::mem::take(&mut self.retired_pending);
                        self.release_retired(retired);
                    }
                } else if !self.retired_pending.is_empty() {
                    let retired = std::mem::take(&mut self.retired_pending);
                    self.release_retired(retired);
                }
                let should_sync = self.dirty
                    && (self.unsynced_bytes >= SYNC_BYTES
                        || self.last_sync.elapsed() >= std::time::Duration::from_millis(max_ms));
                if should_sync {
                    match self.dev.submit_sync() {
                        Ok(sync_token) => {
                            self.sync_inflight = true;
                            self.meta_ops.insert(
                                sync_token,
                                MetaIoKind::DelayedDataSync {
                                    covered_bytes: self.unsynced_bytes,
                                },
                            );
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                        Err(e) => return Err(e),
                    }
                } else if self.cow_inflight.is_none() {
                    let candidate = self
                        .shard_ids
                        .iter()
                        .copied()
                        .find(|&sid| self.shards.get(&sid).is_some_and(|sh| sh.needs_cow_flush()));
                    if let Some(sid) = candidate {
                        let _ = self.maybe_start_cow_flush(sid)?;
                    }
                }
                return Ok(());
            }
            FlushPolicy::Durable { commit_ms } => {
                let has_work = !self.awaiting_sync.is_empty()
                    || self.has_dirty_wal_shards()
                    || self.dirty;
                let should_sync = has_work
                    && (self.awaiting_sync.len() >= DURABLE_BATCH_CAP
                        || self.last_sync.elapsed() >= std::time::Duration::from_millis(commit_ms));
                if !should_sync {
                    if self.cow_inflight.is_none() && self.awaiting_sync.is_empty() {
                        let candidate = self.shard_ids.iter().copied().find(|&sid| {
                            self.shards.get(&sid).is_some_and(|sh| sh.needs_cow_flush())
                        });
                        if let Some(sid) = candidate {
                            let _ = self.maybe_start_cow_flush(sid)?;
                        }
                    }
                    return Ok(());
                }
            }
            FlushPolicy::Fsync => {
                let should_sync = !self.awaiting_sync.is_empty()
                    || ((self.dirty || self.has_dirty_wal_shards())
                        && self.inflight_writes.is_empty());
                if !should_sync {
                    if self.cow_inflight.is_none() && self.awaiting_sync.is_empty() {
                        let candidate = self.shard_ids.iter().copied().find(|&sid| {
                            self.shards.get(&sid).is_some_and(|sh| sh.needs_cow_flush())
                        });
                        if let Some(sid) = candidate {
                            let _ = self.maybe_start_cow_flush(sid)?;
                        }
                    }
                    return Ok(());
                }
            }
        }

        // Strict durability ordering:
        // data_write -> PreWalDataSync -> WAL_write -> PostWalSync -> ACK.
        match self.dev.submit_sync() {
            Ok(sync_token) => {
                let covered_ops = std::mem::take(&mut self.awaiting_sync);
                let covered_bytes = self.unsynced_bytes;
                let covered_retired = std::mem::take(&mut self.retired_pending);
                self.sync_inflight = true;
                self.meta_ops.insert(
                    sync_token,
                    MetaIoKind::PreWalDataSync {
                        covered_ops,
                        covered_bytes,
                        covered_retired,
                    },
                );
                Ok(())
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(()),
            Err(e) => Err(e),
        }
    }

    fn emit_err_for_ops(out: &mut Vec<ExtentCompletion>, ops: Vec<AwaitingSyncOp>, e: &io::Error) {
        for op in ops {
            out.push(ExtentCompletion::Write {
                token: op.token,
                result: Err(clone_io_error(e)),
            });
        }
    }

    fn emit_ok_for_ops(out: &mut Vec<ExtentCompletion>, ops: Vec<AwaitingSyncOp>) {
        for op in ops {
            out.push(ExtentCompletion::Write {
                token: op.token,
                result: Ok(op.new_len),
            });
        }
    }

    fn on_wal_batch_drained(&mut self, out: &mut Vec<ExtentCompletion>) {
        let Some(wb) = self.wal_batch.take() else {
            return;
        };
        if let Some(e) = wb.first_err {
            self.retired_pending.extend(wb.covered_retired);
            Self::emit_err_for_ops(out, wb.covered_ops, &e);
            return;
        }
        if !wb.need_post_sync {
            self.release_retired(wb.covered_retired);
            Self::emit_ok_for_ops(out, wb.covered_ops);
            return;
        }
        match self.dev.submit_sync() {
            Ok(sync_token) => {
                self.sync_inflight = true;
                self.meta_ops.insert(
                    sync_token,
                    MetaIoKind::PostWalSync {
                        covered_ops: wb.covered_ops,
                        covered_bytes: wb.covered_bytes,
                        covered_retired: wb.covered_retired,
                    },
                );
            }
            Err(e) => {
                self.retired_pending.extend(wb.covered_retired);
                Self::emit_err_for_ops(out, wb.covered_ops, &e);
            }
        }
    }

    fn on_cow_pages_drained(&mut self) {
        let Some(ref mut cow) = self.cow_inflight else {
            return;
        };
        let shard = cow.shard;
        if cow.first_err.is_some() {
            let err = cow.first_err.take();
            let _ = err;
            self.abort_cow_inflight();
            return;
        }
        match self.dev.submit_sync() {
            Ok(sync_token) => {
                self.sync_inflight = true;
                self.meta_ops
                    .insert(sync_token, MetaIoKind::CowPageSync { shard });
            }
            Err(_e) => {
                self.abort_cow_inflight();
            }
        }
    }

    /// Poll completed async reads, writes, metadata WAL/CoW writes, and
    /// group-commit syncs into `out`, reusing the store's internal `dev_scratch`
    /// buffer.
    ///
    /// - Read completions release on read CQE.
    /// - `None` / `Delayed` write completions release on write CQE.
    /// - `Durable` / `Fsync` write completions are released ONLY after
    ///   `data_write -> FSYNC -> WAL_write -> FSYNC`.
    pub fn poll_op_completions_into(&mut self, out: &mut Vec<ExtentCompletion>) {
        let mut scratch = std::mem::take(&mut self.dev_scratch);
        scratch.clear();
        self.dev.poll_completions_into(&mut scratch);
        let policy = self.flush_policy;
        let defer_writes = matches!(policy, FlushPolicy::Fsync | FlushPolicy::Durable { .. });
        let mut copyouts = 0u64;

        for c in scratch.drain(..) {
            match c {
                DevCompletion::Read { token, result } => {
                    let res = result.map(|buf| {
                        let len = buf.len();
                        bytes::Bytes::from_owner(crate::device::AlignedOwner::new(
                            Arc::new(buf),
                            0..len,
                        ))
                    });
                    out.push(ExtentCompletion::Read { token, result: res });
                }
                DevCompletion::ReadFixed { token, result } => {
                    let res = result.map(|lease| {
                        let watermark = (lease.pool_class_slots() / 4)
                            .min(if lease.is_small() { 128 } else { 64 });
                        if lease.pool_free_slots_for_class() < watermark {
                            let copied = bytes::Bytes::copy_from_slice(lease.as_slice());
                            drop(lease);
                            copyouts += 1;
                            copied
                        } else {
                            let len = lease.as_slice().len();
                            bytes::Bytes::from_owner(crate::device::FixedBufOwner::new(
                                lease,
                                0..len,
                            ))
                        }
                    });
                    out.push(ExtentCompletion::Read { token, result: res });
                }
                DevCompletion::Write { token, result } => {
                    if let Some(meta_kind) = self.meta_ops.remove(&token) {
                        match meta_kind {
                            MetaIoKind::WalWrite => {
                                if let Some(ref mut wb) = self.wal_batch {
                                    if let Err(e) = result {
                                        if wb.first_err.is_none() {
                                            wb.first_err = Some(e);
                                        }
                                    }
                                    wb.remaining_writes = wb.remaining_writes.saturating_sub(1);
                                    if wb.remaining_writes == 0 {
                                        self.on_wal_batch_drained(out);
                                    }
                                }
                            }
                            MetaIoKind::CowPageWrite => {
                                if let Some(ref mut cow) = self.cow_inflight {
                                    if let Err(e) = result {
                                        if cow.first_err.is_none() {
                                            cow.first_err = Some(e);
                                        }
                                    }
                                    cow.remaining_page_writes =
                                        cow.remaining_page_writes.saturating_sub(1);
                                    if cow.remaining_page_writes == 0 {
                                        self.on_cow_pages_drained();
                                    }
                                }
                            }
                            MetaIoKind::CowManifestWrite { shard } => match result {
                                Ok(()) => {
                                    let seq = self
                                        .cow_inflight
                                        .as_ref()
                                        .map(|c| c.new_checkpoint_seq)
                                        .unwrap_or(0);
                                    match self.dev.submit_sync() {
                                        Ok(sync_token) => {
                                            self.sync_inflight = true;
                                            self.meta_ops.insert(
                                                sync_token,
                                                MetaIoKind::CowManifestSync {
                                                    shard,
                                                    new_checkpoint_seq: seq,
                                                },
                                            );
                                        }
                                        Err(_e) => {
                                            self.abort_cow_inflight();
                                        }
                                    }
                                }
                                Err(_e) => {
                                    self.abort_cow_inflight();
                                }
                            },
                            _ => {}
                        }
                        continue;
                    }
                    let Some(op_token) = self.dev_to_op.remove(&token) else {
                        continue;
                    };
                    let done = if let Some(pw) = self.inflight_writes.get_mut(&op_token) {
                        if let Err(e) = result {
                            if pw.first_err.is_none() {
                                pw.first_err = Some(e);
                            }
                        }
                        pw.remaining_sqes -= 1;
                        pw.remaining_sqes == 0
                    } else {
                        false
                    };
                    if !done {
                        continue;
                    }
                    let mut pw = self.inflight_writes.remove(&op_token).unwrap();
                    match pw.first_err {
                        Some(e) => {
                            // All SQEs for this write have drained; safe to free
                            // newly allocated extents/units now.
                            if !pw.owned_blocks.is_empty() {
                                self.zone_alloc
                                    .free_extents(&pw.owned_blocks, &mut self.unit_cache);
                            }
                            if !pw.owned_units.is_empty() {
                                let _ = self.unit_cache.release(pw.owned_units);
                            }
                            let kind = e.kind();
                            let raw = e.raw_os_error();
                            let msg = if raw.is_none() {
                                e.to_string()
                            } else {
                                String::new()
                            };
                            out.push(ExtentCompletion::Write {
                                token: op_token,
                                result: Err(e),
                            });
                            for extra in pw.extra_ops {
                                let err = match raw {
                                    Some(code) => io::Error::from_raw_os_error(code),
                                    None => io::Error::new(kind, msg.clone()),
                                };
                                out.push(ExtentCompletion::Write {
                                    token: extra.token,
                                    result: Err(err),
                                });
                            }
                        }
                        None => {
                            if let Some(mu) = pw.meta_update {
                                self.apply_pending_meta_update(mu);
                            }
                            for extra in &mut pw.extra_ops {
                                if let Some(mu) = extra.meta_update.take() {
                                    self.apply_pending_meta_update(mu);
                                }
                            }
                            if defer_writes {
                                self.awaiting_sync.push(AwaitingSyncOp {
                                    token: op_token,
                                    new_len: pw.new_len,
                                });
                                for extra in pw.extra_ops {
                                    self.awaiting_sync.push(AwaitingSyncOp {
                                        token: extra.token,
                                        new_len: extra.new_len,
                                    });
                                }
                            } else {
                                if matches!(policy, FlushPolicy::Delayed { .. }) {
                                    self.unsynced_bytes += pw.aligned_bytes;
                                } else {
                                    // Do NOT reset `self.last_sync` under `None`:
                                    // resetting on every write CQE starves timers.
                                    self.unsynced_bytes = 0;
                                }
                                out.push(ExtentCompletion::Write {
                                    token: op_token,
                                    result: Ok(pw.new_len),
                                });
                                for extra in pw.extra_ops {
                                    out.push(ExtentCompletion::Write {
                                        token: extra.token,
                                        result: Ok(extra.new_len),
                                    });
                                }
                            }
                        }
                    }
                }
                DevCompletion::Sync { token, result } => {
                    let Some(meta_kind) = self.meta_ops.remove(&token) else {
                        continue;
                    };
                    self.sync_inflight = false;
                    match meta_kind {
                        MetaIoKind::PreWalDataSync {
                            covered_ops,
                            covered_bytes,
                            covered_retired,
                        } => match result {
                            Ok(()) => {
                                self.drain_legacy_wal_records();
                                match self.submit_pending_wal_writes() {
                                    Ok(0) => {
                                        // No pending WAL delta writes to issue.
                                        self.release_retired(covered_retired);
                                        Self::emit_ok_for_ops(out, covered_ops);
                                        self.unsynced_bytes =
                                            self.unsynced_bytes.saturating_sub(covered_bytes);
                                        self.last_sync = std::time::Instant::now();
                                        if self.awaiting_sync.is_empty()
                                            && !self.has_dirty_wal_shards()
                                            && self.inflight_writes.is_empty()
                                        {
                                            self.dirty = false;
                                        }
                                    }
                                    Ok(count) => {
                                        self.wal_batch = Some(WalBatchInflight {
                                            remaining_writes: count,
                                            covered_ops,
                                            covered_bytes,
                                            covered_retired,
                                            need_post_sync: true,
                                            first_err: None,
                                        });
                                    }
                                    Err(e) => {
                                        self.retired_pending.extend(covered_retired);
                                        Self::emit_err_for_ops(out, covered_ops, &e);
                                    }
                                }
                            }
                            Err(e) => {
                                self.retired_pending.extend(covered_retired);
                                Self::emit_err_for_ops(out, covered_ops, &e);
                            }
                        },
                        MetaIoKind::PostWalSync {
                            covered_ops,
                            covered_bytes,
                            covered_retired,
                        } => match result {
                            Ok(()) => {
                                self.release_retired(covered_retired);
                                Self::emit_ok_for_ops(out, covered_ops);
                                self.unsynced_bytes =
                                    self.unsynced_bytes.saturating_sub(covered_bytes);
                                self.last_sync = std::time::Instant::now();
                                if self.awaiting_sync.is_empty()
                                    && !self.has_dirty_wal_shards()
                                    && self.inflight_writes.is_empty()
                                {
                                    self.dirty = false;
                                }
                            }
                            Err(e) => {
                                self.retired_pending.extend(covered_retired);
                                Self::emit_err_for_ops(out, covered_ops, &e);
                            }
                        },
                        MetaIoKind::DelayedDataSync { covered_bytes } => {
                            if result.is_ok() {
                                self.unsynced_bytes =
                                    self.unsynced_bytes.saturating_sub(covered_bytes);
                                self.last_sync = std::time::Instant::now();
                                if !self.has_dirty_wal_shards() && self.inflight_writes.is_empty() {
                                    self.dirty = false;
                                }
                            }
                        }
                        MetaIoKind::CowPageSync { shard } => {
                            if result.is_ok() {
                                if let Some(ref cow) = self.cow_inflight {
                                    if let Some(sh) = self.shards.get(&shard) {
                                        let base = sh.base_offset;
                                        let (rel_off, ref mbytes) = cow.manifest_write;
                                        let buf = self.copy_to_aligned_buf(mbytes);
                                        match self.dev.submit_write(
                                            base + rel_off,
                                            buf,
                                            mbytes.len(),
                                        ) {
                                            Ok(tok) => {
                                                self.meta_ops.insert(
                                                    tok,
                                                    MetaIoKind::CowManifestWrite { shard },
                                                );
                                            }
                                            Err(_e) => {
                                                self.abort_cow_inflight();
                                            }
                                        }
                                    } else {
                                        self.abort_cow_inflight();
                                    }
                                }
                            } else {
                                self.abort_cow_inflight();
                            }
                        }
                        MetaIoKind::CowManifestSync {
                            shard,
                            new_checkpoint_seq,
                        } => {
                            if result.is_ok() {
                                if let Some(sh) = self.shards.get_mut(&shard) {
                                    sh.mdb.complete_cow_flush(new_checkpoint_seq);
                                    sh.wal_bytes_since_cow = 0;
                                }
                                self.cow_inflight = None;
                            } else {
                                self.abort_cow_inflight();
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        self.dev_scratch = scratch;
        self.read_fixed_copyout_ops += copyouts;
    }

    /// Drain all pending `staging`, WAL, CoW, in-flight writes,
    /// `awaiting_sync`, and `sync_inflight` operations to completion.
    pub fn quiesce(&mut self) -> io::Result<Vec<ExtentCompletion>> {
        let mut out = Vec::new();
        loop {
            if self.staging.is_some() {
                match self.flush_staging() {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    Err(e) => return Err(e),
                }
            }
            self.poll_op_completions_into(&mut out);
            if (!self.awaiting_sync.is_empty()
                || self.has_dirty_wal_shards()
                || !self.retired_pending.is_empty())
                && !self.sync_inflight
                && self.wal_batch.is_none()
            {
                match self.dev.submit_sync() {
                    Ok(sync_token) => {
                        let covered_ops = std::mem::take(&mut self.awaiting_sync);
                        let covered_bytes = self.unsynced_bytes;
                        let covered_retired = std::mem::take(&mut self.retired_pending);
                        self.sync_inflight = true;
                        self.meta_ops.insert(
                            sync_token,
                            MetaIoKind::PreWalDataSync {
                                covered_ops,
                                covered_bytes,
                                covered_retired,
                            },
                        );
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    Err(e) => return Err(e),
                }
            }
            self.dev.submit_pending_now();
            if self.staging.is_none()
                && self.inflight_writes.is_empty()
                && self.awaiting_sync.is_empty()
                && !self.sync_inflight
                && self.wal_batch.is_none()
                && self.cow_inflight.is_none()
                && self.meta_ops.is_empty()
                && !self.has_dirty_wal_shards()
                && self.retired_pending.is_empty()
            {
                let cow_shard = self
                    .shard_ids
                    .iter()
                    .copied()
                    .find(|&sid| self.shards.get(&sid).is_some_and(|sh| sh.needs_cow_flush()));
                if let Some(sid) = cow_shard {
                    if !self.maybe_start_cow_flush(sid)? {
                        if let Some(sh) = self.shards.get_mut(&sid) {
                            sh.wal_bytes_since_cow = 0;
                        }
                    }
                    continue;
                }
                break;
            }
            if !self.inflight_writes.is_empty() || self.sync_inflight || !self.meta_ops.is_empty() {
                std::thread::yield_now();
            }
        }
        self.dirty = false;
        self.unsynced_bytes = 0;
        self.last_sync = std::time::Instant::now();
        Ok(out)
    }

    /// Flush the underlying block device, all pending WAL frames, and any
    /// shards needing a CoW B+tree checkpoint.
    pub fn sync(&mut self) -> io::Result<()> {
        if self.staging.is_some() {
            let _ = self.flush_staging();
        }
        if self.staging.is_some()
            || !self.awaiting_sync.is_empty()
            || self.sync_inflight
            || self.wal_batch.is_some()
            || self.cow_inflight.is_some()
            || !self.meta_ops.is_empty()
            || !self.inflight_writes.is_empty()
            || self.has_dirty_wal_shards()
            || !self.retired_pending.is_empty()
        {
            let _ = self.quiesce()?;
        }
        let sids = self.shard_ids.clone();
        for sid in sids {
            if self
                .shards
                .get(&sid)
                .is_some_and(|sh| sh.wal_bytes_since_cow > 0)
            {
                self.flush_shard_cow_sync(sid)?;
            }
        }
        if self.dirty || self.flush_policy == FlushPolicy::Fsync {
            self.flush_file_data()?;
            self.dirty = false;
            self.last_sync = std::time::Instant::now();
        }
        Ok(())
    }

    #[cfg(test)]
    fn has_pending_wal_ops(&self) -> bool {
        self.has_dirty_wal_shards()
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

    /// Submit an async aligned read for a single-extent/single-unit range using
    /// `ReadFixed` (zero metadata disk I/O on the hot path). Returns the device token.
    pub fn submit_read_range(
        &mut self,
        shard: u16,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> io::Result<Option<u64>> {
        self.submit_read_range_in_pool(shard, 0, chunk_id, offset, len)
    }

    /// Number of `ReadFixed` completions copied out to release scarce pool slots.
    pub fn read_fixed_copyout_ops(&self) -> u64 {
        self.read_fixed_copyout_ops
    }

    /// Poll completed async reads from this store's `BlockDevice` into `out`,
    /// reusing the store's internal completion scratch buffer.
    pub fn poll_read_completions_into(&mut self, out: &mut Vec<(u64, io::Result<bytes::Bytes>)>) {
        self.dev_scratch.clear();
        self.dev.poll_completions_into(&mut self.dev_scratch);
        for c in self.dev_scratch.drain(..) {
            match c {
                crate::device::DevCompletion::Read { token, result } => {
                    let res = result.map(|buf| {
                        let len = buf.len();
                        bytes::Bytes::from_owner(crate::device::AlignedOwner::new(
                            Arc::new(buf),
                            0..len,
                        ))
                    });
                    out.push((token, res));
                }
                crate::device::DevCompletion::ReadFixed { token, result } => {
                    let res = result.map(|lease| {
                        let watermark = (lease.pool_class_slots() / 4)
                            .min(if lease.is_small() { 128 } else { 64 });
                        if lease.pool_free_slots_for_class() < watermark {
                            let copied = bytes::Bytes::copy_from_slice(lease.as_slice());
                            drop(lease);
                            self.read_fixed_copyout_ops += 1;
                            copied
                        } else {
                            let len = lease.as_slice().len();
                            bytes::Bytes::from_owner(crate::device::FixedBufOwner::new(
                                lease,
                                0..len,
                            ))
                        }
                    });
                    out.push((token, res));
                }
                crate::device::DevCompletion::Write { .. }
                | crate::device::DevCompletion::Sync { .. } => {}
            }
        }
    }
}

/// Open a formatted sharded extent store across `lane_count` (`K`) lanes, where
/// `K > 0` and `K` divides `M`.
///
/// Opens all `M` shards with `set_check_integrity_on_open(true)`, verifies
/// disjoint `UnitId` ownership, rebuilds the free list in `UnitManager`, and
/// returns `(UnitManagerHandle, Vec<LaneExtentStore>)`.
pub fn open_lanes(
    path: &Path,
    lane_count: usize,
) -> io::Result<(UnitManagerHandle, Vec<LaneExtentStore>)> {
    let file = Arc::new(OpenOptions::new().read(true).write(true).open(path)?);
    let sb = load_superblock(&file)?;
    let device_class = sb.device_class_enum()?;

    if lane_count == 0 || !(sb.shard_count as usize).is_multiple_of(lane_count) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "lane_count ({lane_count}) must be > 0 and divide shard_count ({})",
                sb.shard_count
            ),
        ));
    }

    // Open all M shards with integrity checking enabled.
    let mut all_shards = Vec::with_capacity(sb.shard_count as usize);
    for s in 0..sb.shard_count {
        all_shards.push(ShardHandle::open_checked(Arc::clone(&file), &sb, s)?);
    }

    // Rebuild free list safely: reject duplicate or out-of-bounds UnitIds.
    let (referenced, _chunk_count) = verify_and_collect_units(&sb, &all_shards)?;

    let discard_file = OpenOptions::new().read(true).write(true).open(path)?;
    let is_block = discard_file
        .metadata()
        .map(|m| {
            use std::os::unix::fs::FileTypeExt;
            m.file_type().is_block_device()
        })
        .unwrap_or(false);
    // Wrap OsDiscarder in a struct owning the File so it closes cleanly.
    struct OwnedOsDiscarder {
        _file: File,
        inner: OsDiscarder,
    }
    impl crate::unit_manager::Discarder for OwnedOsDiscarder {
        fn discard_range(&mut self, unit: UnitId, offset: u64, len: u64) -> io::Result<()> {
            self.inner.discard_range(unit, offset, len)
        }
    }
    let discarder = Box::new(OwnedOsDiscarder {
        inner: OsDiscarder::new(discard_file.as_raw_fd(), device_class, is_block),
        _file: discard_file,
    });

    let standby_target = if lane_count == 1 {
        (sb.unit_count as usize).clamp(1, 512)
    } else {
        // Reserve headroom in the global pool so a single hot lane/shard can
        // dynamically pull zones without idle lanes hoarding all capacity.
        (sb.unit_count as usize / (lane_count * 4)).clamp(1, 64)
    };
    let (mgr, mut caches) = UnitManagerHandle::spawn(
        UnitManagerConfig {
            lane_count,
            unit_count: sb.unit_count,
            alloc_unit_bytes: sb.alloc_unit_bytes,
            data_offset: sb.data_offset,
            standby_target,
            ring_capacity: 1024,
        },
        discarder,
        &referenced,
    );

    let mut per_lane: Vec<(Vec<u16>, FxHashMap<u16, ShardHandle>)> = (0..lane_count)
        .map(|_| (Vec::new(), FxHashMap::default()))
        .collect();
    for sh in all_shards {
        let lane = (sh.shard_id as usize) % lane_count;
        per_lane[lane].0.push(sh.shard_id);
        per_lane[lane].1.insert(sh.shard_id, sh);
    }

    let zone_blocks = (sb.alloc_unit_bytes / EXTENT_BLOCK_SIZE) as u32;
    let mut stores = Vec::with_capacity(lane_count);
    for (lane, (shard_ids, shards)) in per_lane.into_iter().enumerate() {
        let mut index = FxHashMap::default();
        let mut zone_alloc = LaneZoneAllocator::new(sb.alloc_unit_bytes);
        let mut restored_zones: FxHashMap<UnitId, (u16, HierarchicalBitmap)> =
            FxHashMap::default();
        for (&sid, sh) in &shards {
            for (pool_id, cid, meta) in sh.all_chunks_with_pools()? {
                for ext in meta.block_extents.as_slice() {
                    let mut cur = ext.offset_blocks;
                    let end = ext.end_blocks();
                    while cur < end {
                        let uid = (cur / zone_blocks as u64) as UnitId;
                        let zbase = uid as u64 * zone_blocks as u64;
                        let part_end = end.min(zbase + zone_blocks as u64);
                        let rel = (cur - zbase) as u32;
                        let part_len = (part_end - cur) as u32;
                        let (_, bm) = restored_zones
                            .entry(uid)
                            .or_insert_with(|| (sid, HierarchicalBitmap::new_all_free(zone_blocks)));
                        bm.mark_used(rel, part_len);
                        cur = part_end;
                    }
                }
                index.insert((sid, pool_id, cid), meta);
            }
        }
        for (uid, (owner_shard, bm)) in restored_zones {
            zone_alloc.restore_zone(ZoneState {
                unit_id: uid,
                owner_shard,
                kind: ZoneKind::FreeExtent,
                cursor_blocks: 0,
                live_blocks: 0,
                sealed: false,
                bitmap: Some(bm),
            });
        }
        let dev = BlockDevice::open_for_lane(&DeviceConfig {
            path: path.to_path_buf(),
            mode: IoMode::Direct,
            read_only: false,
            create_bytes: None,
            nsid: 1,
            flush_policy: FlushPolicy::Fsync,
        })?;
        stores.push(LaneExtentStore {
            lane,
            shard_ids,
            shards,
            index,
            dev,
            unit_cache: caches.remove(0),
            zone_alloc,
            superblock: sb.clone(),
            data_offset: sb.data_offset,
            alloc_unit_bytes: sb.alloc_unit_bytes,
            dev_scratch: Vec::new(),
            read_fixed_copyout_ops: 0,
            flush_policy: FlushPolicy::Fsync,
            dirty: false,
            last_sync: std::time::Instant::now(),
            tail_cache: FxHashMap::default(),
            inflight_writes: FxHashMap::default(),
            dev_to_op: FxHashMap::default(),
            awaiting_sync: Vec::new(),
            sync_inflight: false,
            meta_ops: FxHashMap::default(),
            wal_batch: None,
            pending_wal_writes: VecDeque::new(),
            retired_pending: RetiredExtents::default(),
            cow_inflight: None,
            unsynced_bytes: 0,
            next_synth_token: 1,
            staging: None,
            wal_buf: Vec::new(),
            wal_records: Vec::new(),
            wal_seq: 0,
            buf_pool_4k: crate::device::AlignedBufPool::new(4096, 512),
            buf_pool_64k: crate::device::AlignedBufPool::new(65536, 256),
            buf_pool_2m: crate::device::AlignedBufPool::new(STAGING_BUF_BYTES, 8),
        });
    }

    Ok((mgr, stores))
}

impl Drop for LaneExtentStore {
    fn drop(&mut self) {
        if self.staging.is_some()
            || !self.inflight_writes.is_empty()
            || !self.awaiting_sync.is_empty()
            || self.sync_inflight
            || self.wal_batch.is_some()
            || self.cow_inflight.is_some()
            || !self.meta_ops.is_empty()
            || self.has_dirty_wal_shards()
        {
            let _ = self.quiesce();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    fn temp_path(tag: &str) -> PathBuf {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "sharded_extent_{tag}_{}_{id}.img",
            std::process::id()
        ))
    }

    fn test_fmt() -> ExtentFormatConfig {
        ExtentFormatConfig {
            device_class: DeviceClass::Nvme,
            shard_count: Some(8),
            alloc_unit_bytes: 8192,
            unit_count: 16,
            shard_meta_len: 1024 * 1024, // 1 MiB per shard
        }
    }

    #[test]
    fn cross_k_restart_preserves_all_chunks_and_zero_leaks() {
        let path = temp_path("cross_k");
        let sb = format_extent_store(&path, &test_fmt()).expect("format");
        assert_eq!(sb.shard_count, 8);

        // Populate across K = 4 lanes (1 chunk per shard, each 8192 bytes).
        let mut expected: Vec<(u16, ChunkId, Vec<u8>)> = Vec::new();
        {
            let (mgr, mut lanes) = open_lanes(&path, 4).expect("open K=4");
            for s in 0..8u16 {
                let lane = (s as usize) % 4;
                let cid = 1000 + s as ChunkId;
                let data = vec![(0x10 + s) as u8; 8192];
                lanes[lane].create(s, cid).expect("create");
                lanes[lane].append(s, cid, 0, &data).expect("append");
                lanes[lane].seal(s, cid).expect("seal");
                expected.push((s, cid, data));
            }
            drop(lanes);
            mgr.shutdown();
        }

        // Reopen with K = 1 lane and verify byte-for-byte.
        {
            let (mgr, lanes) = open_lanes(&path, 1).expect("open K=1");
            assert_eq!(lanes[0].shard_ids().len(), 8);
            for (s, cid, data) in &expected {
                let got = lanes[0].read_range(*s, *cid, 0, data.len()).expect("read");
                assert_eq!(&got, data);
            }
            drop(lanes);
            mgr.shutdown();
        }

        // Reopen with K = 8 lanes and verify byte-for-byte.
        {
            let (mgr, lanes) = open_lanes(&path, 8).expect("open K=8");
            for (s, cid, data) in &expected {
                let lane = (*s as usize) % 8;
                let got = lanes[lane]
                    .read_range(*s, *cid, 0, data.len())
                    .expect("read");
                assert_eq!(&got, data);
            }
            drop(lanes);
            mgr.shutdown();
        }

        let report = fsck_extent_store(&path).expect("fsck");
        assert_eq!(report.chunk_count, 8);
        assert_eq!(report.used_units, 8);
        assert_eq!(report.free_units, 8);

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn corrupt_shard_refuses_open_and_fsck() {
        let path = temp_path("corrupt_shard");
        let sb = format_extent_store(&path, &test_fmt()).expect("format");

        {
            let (mgr, mut lanes) = open_lanes(&path, 4).expect("open");
            lanes[3].create(3, 42).unwrap();
            lanes[3].append(3, 42, 0, &vec![0xABu8; 4096]).unwrap();
            drop(lanes);
            mgr.shutdown();
        }

        // Flip bytes inside BOTH Manifest A and Manifest B of shard 3.
        let shard3_base = sb.meta_offset + 3 * sb.shard_meta_len;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        for off in [MANIFEST_A_OFFSET, MANIFEST_B_OFFSET] {
            let mut buf = [0u8; 64];
            file.read_exact_at(&mut buf, shard3_base + off).unwrap();
            for b in &mut buf {
                *b ^= 0xFF;
            }
            file.write_all_at(&buf, shard3_base + off).unwrap();
        }
        file.sync_all().unwrap();
        drop(file);

        assert!(open_lanes(&path, 4).is_err(), "corrupt shard must refuse open");
        assert!(
            fsck_extent_store(&path).is_err(),
            "fsck must report corrupt shard"
        );

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn metadata_headroom_floor_blocks_create_but_allows_delete() {
        let path = temp_path("headroom");
        let cfg = ExtentFormatConfig {
            device_class: DeviceClass::CmrHdd,
            shard_count: Some(1),
            alloc_unit_bytes: 4096,
            unit_count: 8,
            shard_meta_len: 128 * 1024, // small region to hit >= 90% easily
        };
        let _sb = format_extent_store(&path, &cfg).expect("format");

        {
            let (mgr, mut lanes) = open_lanes(&path, 1).expect("open");
            lanes[0].create(0, 77).expect("create before full");
            lanes[0].append(0, 77, 0, &vec![0x5Au8; 4096]).expect("append");

            // Force shard 0's mdb allocated bytes to 91% of usable capacity.
            let usable = lanes[0].shard(0).unwrap().usable_cap;
            let over_90 = (usable * 91) / 100;
            lanes[0].shard_mut(0).unwrap().forced_used_bytes = Some(over_90);

            // Create and append must fail with StorageFull.
            let err = lanes[0].create(0, 78).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::StorageFull);
            let err = lanes[0].append(0, 77, 4096, &[0u8; 4]).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::StorageFull);

            // Read, seal, and delete still succeed at >= 90%.
            assert_eq!(lanes[0].read_range(0, 77, 0, 4096).unwrap(), vec![0x5Au8; 4096]);
            lanes[0].seal(0, 77).expect("seal must succeed at >= 90%");
            lanes[0].delete(0, 77).expect("delete must succeed at >= 90%");

            drop(lanes);
            mgr.shutdown();
        }

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn fsck_detects_duplicate_unit_id() {
        let path = temp_path("dup_unit");
        let sb = format_extent_store(&path, &test_fmt()).expect("format");

        // Write two shards directly referencing the same UnitId (0).
        let file = Arc::new(
            OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .unwrap(),
        );
        let meta = ChunkExtentMeta {
            len: 4096,
            sealed: true,
            crc: 0,
            extents: vec![0],
            block_extents: ExtentList::Empty,
        };
        for s in [0u16, 1u16] {
            let mut sh = ShardHandle::open_checked(Arc::clone(&file), &sb, s).unwrap();
            sh.mdb_put_in_pool(0, 10 + s as ChunkId, &meta).unwrap();
            sh.flush_wal_sync_for_test().unwrap();
            drop(sh);
        }
        drop(file);

        let err = fsck_extent_store(&path).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(
            err.to_string().contains("duplicate UnitId 0"),
            "unexpected error: {err}"
        );

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn read_fixed_copyout_valve_frees_slot_below_watermark() {
        let path = temp_path("copyout_valve");
        let cfg = ExtentFormatConfig {
            device_class: DeviceClass::Nvme,
            shard_count: Some(1),
            alloc_unit_bytes: 64 * 1024,
            unit_count: 4,
            shard_meta_len: 1024 * 1024,
        };
        let _ = format_extent_store(&path, &cfg).expect("format");
        let (mgr, mut lanes) = open_lanes(&path, 1).expect("open");
        let store = &mut lanes[0];

        let mut payload = vec![0x6Bu8; 64 * 1024];
        payload[0..4].copy_from_slice(b"VALV");
        payload[4096..4100].copy_from_slice(b"SUB1");
        store.create(0, 1).unwrap();
        store.append(0, 1, 0, &payload).unwrap();
        store.seal(0, 1).unwrap();

        let ring = Arc::new(laneio::Ring::new(128, 256).unwrap());
        let Some(pool) = ring.ensure_tiered_read_buf_pool(1) else {
            eprintln!("skipping read_fixed_copyout_valve test: register_buffers unavailable");
            drop(lanes);
            mgr.shutdown();
            let _ = std::fs::remove_file(path);
            return;
        };
        assert_eq!(pool.small_slots(), 64);
        assert_eq!(pool.large_slots(), 12);
        let source = Arc::new(laneio::RingSource::new(
            Arc::clone(&ring),
            laneio::DOMAIN_DEVICE,
        ));
        store.attach_lane(source).unwrap();

        let drive_one = |ring: &laneio::Ring| {
            for _ in 0..100_000 {
                let _ = ring.submit();
                let mut got = Vec::new();
                ring.with(|io| {
                    for cqe in io.completion() {
                        got.push((cqe.user_data(), cqe.result()));
                    }
                });
                let hit = got
                    .iter()
                    .any(|(ud, _)| laneio::domain_of(*ud) == laneio::DOMAIN_DEVICE);
                for (ud, res) in got {
                    ring.park(ud, res);
                }
                if hit {
                    return;
                }
                std::thread::yield_now();
            }
            panic!("device completion did not arrive");
        };

        let mut out = Vec::new();

        // Above watermark (small: 63 free >= 16): stays zero-copy and holds the slot.
        let tok0 = store.submit_read_range(0, 1, 0, 4096).unwrap().unwrap();
        store.submit_pending_now();
        drive_one(&ring);
        store.poll_read_completions_into(&mut out);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].0, tok0);
        let zc = out.pop().unwrap().1.unwrap();
        assert_eq!(&zc[..], &payload[..4096]);
        assert_eq!(store.read_fixed_copyout_ops(), 0);
        assert_eq!(pool.small_free_slots(), 63);
        drop(zc);
        assert_eq!(pool.small_free_slots(), 64);

        // Below watermark (small: hold 49 -> 15 free < 16): copies out and frees slot immediately.
        let held_small: Vec<_> = (0..49).map(|_| pool.try_acquire(4096).unwrap()).collect();
        assert_eq!(pool.small_free_slots(), 15);
        let tok1 = store.submit_read_range(0, 1, 4096, 4096).unwrap().unwrap();
        store.submit_pending_now();
        drive_one(&ring);
        store.poll_read_completions_into(&mut out);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].0, tok1);
        let copied_small = out.pop().unwrap().1.unwrap();
        assert_eq!(&copied_small[..], &payload[4096..8192]);
        assert_eq!(store.read_fixed_copyout_ops(), 1);
        assert_eq!(pool.small_free_slots(), 15);
        drop(copied_small);
        drop(held_small);
        assert_eq!(pool.small_free_slots(), 64);

        // Below watermark (large: hold 10 -> 2 free < 3): copies out and frees slot immediately.
        let held_large: Vec<_> = (0..10).map(|_| pool.try_acquire(64 * 1024).unwrap()).collect();
        assert_eq!(pool.large_free_slots(), 2);
        let tok2 = store.submit_read_range(0, 1, 0, 64 * 1024).unwrap().unwrap();
        store.submit_pending_now();
        drive_one(&ring);
        store.poll_read_completions_into(&mut out);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].0, tok2);
        let copied_large = out.pop().unwrap().1.unwrap();
        assert_eq!(&copied_large[..], &payload[..]);
        assert_eq!(store.read_fixed_copyout_ops(), 2);
        assert_eq!(pool.large_free_slots(), 2);
        drop(copied_large);
        drop(held_large);
        assert_eq!(pool.large_free_slots(), 12);

        store.detach_lane().unwrap();
        drop(lanes);
        mgr.shutdown();
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn pool_chunks_persist_across_reopen_and_isolate_pools() {
        let path = temp_path("pool_chunks");
        let _sb = format_extent_store(&path, &test_fmt()).expect("format");

        // Create same chunk_id=42 across pools 0, 1, 2 with distinct payloads,
        // plus an extra chunk_id=100 in pool 1.
        let p0 = vec![0xA0u8; 4096];
        let p1_42 = vec![0xB1u8; 4096];
        let p1_100 = vec![0xB2u8; 4096];
        let p2 = vec![0xC2u8; 4096];

        {
            let (mgr, mut lanes) = open_lanes(&path, 2).expect("open K=2");
            let store = &mut lanes[0]; // owns shards 0, 2, 4, 6
            store.create_in_pool(0, 0, 42).unwrap();
            store.append_in_pool(0, 0, 42, 0, &p0).unwrap();
            store.seal_in_pool(0, 0, 42).unwrap();

            store.create_in_pool(0, 1, 42).unwrap();
            store.append_in_pool(0, 1, 42, 0, &p1_42).unwrap();
            store.seal_in_pool(0, 1, 42).unwrap();

            store.put_whole_in_pool(2, 1, 100, &p1_100).unwrap();

            store.create_in_pool(0, 2, 42).unwrap();
            store.append_in_pool(0, 2, 42, 0, &p2).unwrap();
            store.seal_in_pool(0, 2, 42).unwrap();

            // Pool isolation on read_range_in_pool.
            assert_eq!(store.read_range_in_pool(0, 0, 42, 0, p0.len()).unwrap(), p0);
            assert_eq!(
                store.read_range_in_pool(0, 1, 42, 0, p1_42.len()).unwrap(),
                p1_42
            );
            assert_eq!(
                store.read_range_in_pool(2, 1, 100, 0, p1_100.len()).unwrap(),
                p1_100
            );
            assert_eq!(store.read_range_in_pool(0, 2, 42, 0, p2.len()).unwrap(), p2);

            // list_pool_chunks across owned shards with cursor & limit.
            assert_eq!(store.list_pool_chunks(0, 0, 10), vec![42]);
            assert_eq!(store.list_pool_chunks(1, 0, 10), vec![42, 100]);
            assert_eq!(store.list_pool_chunks(1, 0, 1), vec![42]);
            assert_eq!(store.list_pool_chunks(1, 50, 10), vec![100]);
            assert_eq!(store.list_pool_chunks(2, 0, 10), vec![42]);
            assert_eq!(store.list_pool_chunks(3, 0, 10), Vec::<ChunkId>::new());
            assert_eq!(store.used_bytes(), 4 * 4096);
            assert_eq!(store.device_class().unwrap(), DeviceClass::Nvme);
            assert_eq!(store.superblock().shard_count, 8);

            // Delete in pool 1 must not affect pool 0 or pool 2.
            store.delete_in_pool(0, 1, 42).unwrap();
            assert!(store.read_range_in_pool(0, 1, 42, 0, 1).is_err());
            assert_eq!(store.read_range_in_pool(0, 0, 42, 0, p0.len()).unwrap(), p0);
            assert_eq!(store.read_range_in_pool(0, 2, 42, 0, p2.len()).unwrap(), p2);

            drop(lanes);
            mgr.shutdown();
        }

        // Reopen and verify persistence across K=1.
        {
            let (mgr, lanes) = open_lanes(&path, 1).expect("reopen K=1");
            let store = &lanes[0];
            assert_eq!(store.read_range_in_pool(0, 0, 42, 0, p0.len()).unwrap(), p0);
            assert!(store.read_range_in_pool(0, 1, 42, 0, 1).is_err());
            assert_eq!(
                store.read_range_in_pool(2, 1, 100, 0, p1_100.len()).unwrap(),
                p1_100
            );
            assert_eq!(store.read_range_in_pool(0, 2, 42, 0, p2.len()).unwrap(), p2);
            assert_eq!(store.list_pool_chunks(1, 0, 10), vec![100]);
            drop(lanes);
            mgr.shutdown();
        }

        let report = fsck_extent_store(&path).expect("fsck");
        assert_eq!(report.chunk_count, 3);
        assert_eq!(report.used_units, 3);
        assert_eq!(report.free_units, 13);

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn flush_policies_and_group_commit_persist_across_reopen() {
        let path = temp_path("flush_policies");
        let _sb = format_extent_store(&path, &test_fmt()).expect("format");

        let cases = [
            (0u16, 101u128, FlushPolicy::Fsync, vec![0x11u8; 4096]),
            (1u16, 102u128, FlushPolicy::None, vec![0x22u8; 4096]),
            (2u16, 103u128, FlushPolicy::Delayed { max_ms: 50 }, vec![0x33u8; 4096]),
            (
                3u16,
                104u128,
                FlushPolicy::Durable { commit_ms: 20 },
                vec![0x44u8; 4096],
            ),
        ];

        {
            let (mgr, mut lanes) = open_lanes(&path, 1).expect("open");
            let store = &mut lanes[0];
            assert_eq!(store.flush_policy(), FlushPolicy::Fsync);

            for (shard, cid, policy, payload) in &cases {
                store.set_flush_policy(*policy);
                assert_eq!(store.flush_policy(), *policy);
                store.create(*shard, *cid).unwrap();
                store.append(*shard, *cid, 0, payload).unwrap();
                store.seal(*shard, *cid).unwrap();

                match policy {
                    FlushPolicy::Fsync | FlushPolicy::None => {
                        assert!(!store.dirty, "dirty must be false for {policy:?}");
                    }
                    FlushPolicy::Delayed { .. } => {
                        assert!(store.dirty, "dirty must be true for Delayed");
                        store.maybe_group_commit().unwrap();
                        assert!(store.dirty, "Delayed does not auto-sync on maybe_group_commit");
                        store.sync().unwrap();
                        assert!(!store.dirty, "sync must clear dirty");
                    }
                    FlushPolicy::Durable { commit_ms } => {
                        assert!(store.dirty, "dirty must be true for Durable");
                        // Immediately calling maybe_group_commit before timer elapses stays dirty.
                        store.maybe_group_commit().unwrap();
                        if store.last_sync.elapsed() < std::time::Duration::from_millis(*commit_ms) {
                            assert!(store.dirty);
                        }
                        std::thread::sleep(std::time::Duration::from_millis(*commit_ms + 10));
                        store.maybe_group_commit().unwrap();
                        assert!(!store.dirty, "maybe_group_commit must flush after commit_ms");
                    }
                }
            }

            // Verify writes are readable immediately before reopen.
            for (shard, cid, _, payload) in &cases {
                assert_eq!(store.read_range(*shard, *cid, 0, payload.len()).unwrap(), *payload);
            }

            store.sync().unwrap();
            drop(lanes);
            mgr.shutdown();
        }

        // Reopen and verify all chunks persisted across policies.
        {
            let (mgr, lanes) = open_lanes(&path, 1).expect("reopen");
            let store = &lanes[0];
            for (shard, cid, _, payload) in &cases {
                assert_eq!(store.read_range(*shard, *cid, 0, payload.len()).unwrap(), *payload);
            }
            drop(lanes);
            mgr.shutdown();
        }

        let report = fsck_extent_store(&path).expect("fsck");
        assert_eq!(report.chunk_count, 4);
        assert_eq!(report.used_units, 4);
        assert_eq!(report.free_units, 12);

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn async_durable_group_commit_defers_ack_until_fsync() {
        let path = temp_path("async_durable_gc");
        let _sb = format_extent_store(&path, &test_fmt()).expect("format");

        let p1 = vec![0x31u8; 4096];
        let p2 = vec![0x32u8; 4096];
        let p3 = vec![0x33u8; 4096];

        {
            let (mgr, mut lanes) = open_lanes(&path, 1).expect("open");
            let store = &mut lanes[0];
            store.set_flush_policy(FlushPolicy::Durable { commit_ms: 5000 });

            // Submit two whole-chunk puts across different shards (batched dirty_meta).
            let tok1 = match store.submit_put_whole_in_pool(0, 0, 1, &p1).unwrap() {
                ExtentSubmit::Pending(t) => t,
                other => panic!("expected Pending, got {other:?}"),
            };
            let tok2 = match store.submit_put_whole_in_pool(1, 0, 2, &p2).unwrap() {
                ExtentSubmit::Pending(t) => t,
                other => panic!("expected Pending, got {other:?}"),
            };
            store.flush_staging().unwrap();
            // P0-04: metadata WAL ops must not be staged until data write CQEs complete.
            assert!(!store.has_pending_wal_ops());

            let mut out = Vec::new();
            // Poll until both write CQEs complete; neither ACK may be released yet.
            for _ in 0..10_000 {
                store.poll_op_completions_into(&mut out);
                if store.awaiting_sync.len() == 2 {
                    break;
                }
                std::thread::yield_now();
            }
            assert_eq!(store.awaiting_sync.len(), 2);
            assert!(store.has_pending_wal_ops());
            assert!(
                out.is_empty(),
                "Durable write ACKs must NOT fire before IORING_OP_FSYNC completes"
            );

            // Check flush_async timer does not fire yet.
            store.flush_async().unwrap();
            assert!(!store.sync_inflight);

            // Force commit via quiesce (flushes dirty_meta with Durability::None + 1 fsync).
            let mut drained = store.quiesce().unwrap();
            out.append(&mut drained);
            assert_eq!(out.len(), 2);
            let mut tokens: Vec<u64> = out
                .iter()
                .map(|c| match c {
                    ExtentCompletion::Write { token, result } => {
                        assert_eq!(*result.as_ref().unwrap(), 4096);
                        *token
                    }
                    _ => panic!("expected Write completion"),
                })
                .collect();
            tokens.sort_unstable();
            let mut expected = vec![tok1, tok2];
            expected.sort_unstable();
            assert_eq!(tokens, expected);
            assert!(!store.has_pending_wal_ops());
            assert!(store.awaiting_sync.is_empty());

            // Under FlushPolicy::None, write CQE releases immediately without fsync and must
            // NOT reset `last_sync` (otherwise the 50 ms dirty_meta timer starves).
            store.set_flush_policy(FlushPolicy::None);
            store.last_sync = std::time::Instant::now() - std::time::Duration::from_millis(60);
            let tok3 = match store.submit_put_whole_in_pool(2, 1, 3, &p3).unwrap() {
                ExtentSubmit::Pending(t) => t,
                other => panic!("expected Pending, got {other:?}"),
            };
            store.flush_staging().unwrap();
            out.clear();
            for _ in 0..10_000 {
                store.poll_op_completions_into(&mut out);
                if !out.is_empty() {
                    break;
                }
                std::thread::yield_now();
            }
            assert_eq!(out.len(), 1);
            match &out[0] {
                ExtentCompletion::Write { token, result } => {
                    assert_eq!(*token, tok3);
                    assert_eq!(*result.as_ref().unwrap(), 4096);
                }
                _ => panic!("expected Write completion"),
            }
            store.flush_async().unwrap();
            assert!(!store.has_pending_wal_ops());

            // Async read in pool 1 returns exact bytes.
            let rtok = store
                .submit_read_range_in_pool(2, 1, 3, 0, p3.len())
                .unwrap()
                .unwrap();
            out.clear();
            for _ in 0..10_000 {
                store.poll_op_completions_into(&mut out);
                if !out.is_empty() {
                    break;
                }
                std::thread::yield_now();
            }
            assert_eq!(out.len(), 1);
            match &out[0] {
                ExtentCompletion::Read { token, result } => {
                    assert_eq!(*token, rtok);
                    assert_eq!(result.as_ref().unwrap().as_ref(), p3.as_slice());
                }
                _ => panic!("expected Read completion"),
            }

            store.sync().unwrap();
            drop(lanes);
            mgr.shutdown();
        }

        // Reopen and verify all three chunks persisted via batched dirty_meta.
        {
            let (mgr, lanes) = open_lanes(&path, 1).expect("reopen");
            let store = &lanes[0];
            assert_eq!(store.read_range_in_pool(0, 0, 1, 0, p1.len()).unwrap(), p1);
            assert_eq!(store.read_range_in_pool(1, 0, 2, 0, p2.len()).unwrap(), p2);
            assert_eq!(store.read_range_in_pool(2, 1, 3, 0, p3.len()).unwrap(), p3);
            drop(lanes);
            mgr.shutdown();
        }

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn async_sub_4k_append_uses_tail_cache_and_evicts_on_seal() {
        let path = temp_path("async_tail_cache");
        let _sb = format_extent_store(&path, &test_fmt()).expect("format");

        let (mgr, mut lanes) = open_lanes(&path, 1).expect("open");
        let store = &mut lanes[0];
        store.set_flush_policy(FlushPolicy::Durable { commit_ms: 0 });
        store.create_in_pool(0, 0, 99).unwrap();

        let part1 = vec![0xA1u8; 500];
        let part2 = vec![0xB2u8; 700];
        let part3 = vec![0xC3u8; 3200]; // crosses 4 KiB boundary into second block

        let s1 = store.submit_append_in_pool(0, 0, 99, 0, &part1).unwrap();
        assert!(matches!(s1, ExtentSubmit::Pending(_)));
        assert!(store.tail_cache.contains_key(&(0, 0, 99)));
        assert_eq!(store.tail_cache.get(&(0, 0, 99)).unwrap().valid_len, 500);

        // Second sub-4 KiB append hits tail_cache (zero reads issued).
        let reads_before = store.dev.io_counters().dev_reads;
        let s2 = store.submit_append_in_pool(0, 0, 99, 500, &part2).unwrap();
        assert!(matches!(s2, ExtentSubmit::Pending(_)));
        assert_eq!(store.dev.io_counters().dev_reads, reads_before);
        assert_eq!(store.tail_cache.get(&(0, 0, 99)).unwrap().valid_len, 1200);

        // Third append crosses 4096 boundary without any pread RMW.
        let s3 = store.submit_append_in_pool(0, 0, 99, 1200, &part3).unwrap();
        assert!(matches!(s3, ExtentSubmit::Pending(_)));
        assert_eq!(store.dev.io_counters().dev_reads, reads_before);
        assert_eq!(store.tail_cache.get(&(0, 0, 99)).unwrap().valid_len, 304);

        // Seal evicts tail_cache and parks a durable token.
        let seal_sub = store.submit_seal_in_pool(0, 0, 99).unwrap();
        assert!(matches!(seal_sub, ExtentSubmit::Pending(_)));
        assert!(!store.tail_cache.contains_key(&(0, 0, 99)));

        let _ = store.quiesce().unwrap();
        store.sync().unwrap();

        let mut expected = Vec::new();
        expected.extend_from_slice(&part1);
        expected.extend_from_slice(&part2);
        expected.extend_from_slice(&part3);
        let got = store.read_range_in_pool(0, 0, 99, 0, expected.len()).unwrap();
        assert_eq!(got, expected);

        drop(lanes);
        mgr.shutdown();
        let _ = std::fs::remove_file(path);
    }
}
