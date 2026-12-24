//! Persistent sharded fixed-unit extent store.
//!
//! Splits a single device/file into:
//! - A/B CRC32-protected `ExtentSuperblock`s at offsets `0` and `4096` (`MZEX`)
//! - `M` independent `morze-mdb` shard regions (`[meta_offset + s * shard_meta_len .. + shard_meta_len)`)
//! - A shared pool of `unit_count` fixed-size `alloc_unit_bytes` data units starting at `data_offset`
//!
//! Runtime lane assignment (`open_lanes(path, K)` where `K` divides `M`) assigns
//! shards `{ s in 0..M | s % K == L }` exclusively to lane `L`, each with its
//! own `BlockDevice` fd and lock-free `LaneUnitCache`.

use std::cell::Cell;
use std::collections::{BTreeSet, VecDeque};
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::sync::Arc;

use morze_mdb::{ShardLayout, PAGE_SIZE as MDB_PAGE_SIZE};

use crate::device::{AlignedBuf, BlockDevice, DevCompletion, FlushPolicy, ALIGN};
use crate::extent_alloc::{Extent, ExtentList, LaneZoneAllocator};
use crate::unit_manager::{DeviceClass, LaneUnitCache, UnitId};
use crate::FxHashMap;

mod flush;
mod ops_async;
mod ops_async_admin;
mod ops_sync;
mod recovery;
#[cfg(test)]
mod tests;

use recovery::ShardHandle;
pub use recovery::{format_extent_store, fsck_extent_store, open_lanes, ExtentFsckReport};

/// 128-bit chunk identifier.
pub type ChunkId = u128;

/// Deterministic splitmix64 placement group hash matching
/// `morze-cnode-proto` (`cnode::placement::chunk_pg`).
#[inline]
pub fn chunk_pg(chunk_id: ChunkId, pg_count: u64) -> u64 {
    assert!(pg_count.is_power_of_two() && pg_count > 0);
    let mut z = (chunk_id as u64) ^ ((chunk_id >> 64) as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    (z ^ (z >> 31)) & (pg_count - 1)
}

/// Per-chunk extent metadata stored in each shard's `morze-mdb` CoW B+tree.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ChunkExtentMeta {
    pub len: u64,
    pub sealed: bool,
    pub crc: u32,
    pub extents: Vec<UnitId>,
    /// Variable 4 KiB-aligned extents (empty for fixed-unit entries).
    pub block_extents: ExtentList,
    /// Out-of-band chunk version `(epoch, seq)` for replicated pool writes.
    /// `(0, 0)` is unversioned and adds zero bytes on disk.
    pub version: (u64, u32),
    /// Per-pool implicit encoding / subpool tag (`0` = pool default, adds zero bytes on disk).
    pub encoding_id: u8,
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

pub(super) struct StagingOp {
    pub(super) token: u64,
    pub(super) new_len: u64,
    pub(super) meta_update: Option<PendingMetaUpdate>,
}

pub(super) struct StagingBatch {
    pub(super) dev_off: u64,
    pub(super) len: usize,
    pub(super) buf: AlignedBuf,
    pub(super) ops: Vec<StagingOp>,
}

/// Cached 4 KiB partial tail block for an open chunk so sub-4 KiB appends
/// avoid issuing an RMW read.
pub(super) struct TailBlock {
    pub(super) aligned_dev_off: u64,
    pub(super) valid_len: usize,
    pub(super) data: [u8; ALIGN as usize],
    pub(super) slot: usize,
    pub(super) referenced: bool,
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
pub(super) struct RetiredExtents {
    pub(super) legacy_units: Vec<UnitId>,
    pub(super) block_extents: Vec<ExtentList>,
}

impl RetiredExtents {
    pub(super) fn is_empty(&self) -> bool {
        self.legacy_units.is_empty() && self.block_extents.is_empty()
    }

    pub(super) fn push_legacy(&mut self, units: Vec<UnitId>) {
        if !units.is_empty() {
            self.legacy_units.extend(units);
        }
    }

    pub(super) fn push_blocks(&mut self, blocks: ExtentList) {
        if !blocks.is_empty() {
            self.block_extents.push(blocks);
        }
    }

    pub(super) fn extend(&mut self, other: RetiredExtents) {
        self.legacy_units.extend(other.legacy_units);
        self.block_extents.extend(other.block_extents);
    }
}

#[derive(Clone)]
pub(super) struct PendingWalWrite {
    pub(super) shard: u16,
    pub(super) seq: u64,
    pub(super) dev_off: u64,
    pub(super) buf: Arc<AlignedBuf>,
    pub(super) len: usize,
}

pub(super) struct PendingMetaUpdate {
    pub(super) shard: u16,
    pub(super) pool_id: u32,
    pub(super) chunk_id: ChunkId,
    pub(super) meta: ChunkExtentMeta,
    pub(super) prev_meta: Option<ChunkExtentMeta>,
    pub(super) old_legacy: Vec<UnitId>,
    pub(super) old_blocks: ExtentList,
    pub(super) is_delete: bool,
}

pub(super) struct PendingWrite {
    pub(super) key: (u16, u32, ChunkId),
    pub(super) new_len: u64,
    pub(super) aligned_bytes: u64,
    pub(super) remaining_sqes: usize,
    pub(super) first_err: Option<io::Error>,
    /// Newly allocated variable block extents owned by this write; freed on
    /// CQE drain if `first_err.is_some()`.
    pub(super) owned_blocks: ExtentList,
    /// Newly allocated legacy units owned by this write; released on CQE drain
    /// if `first_err.is_some()`.
    pub(super) owned_units: Vec<UnitId>,
    /// Deferred metadata WAL update applied in FIFO order via `KeyPipeline`.
    pub(super) meta_update: Option<PendingMetaUpdate>,
    /// Whether this write originated from `flush_staging()`, in which case
    /// `meta_update.meta.block_extents` on primary and `extra_ops` are owned
    /// exclusively by this write and must be freed on CQE error rollback.
    pub(super) is_staging: bool,
    /// Additional ops coalesced into the same sequential staging SQE.
    pub(super) extra_ops: Vec<StagingOp>,
}

pub(super) struct AwaitingSyncOp {
    pub(super) token: u64,
    pub(super) new_len: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum KeyOpKind {
    Create,
    Put,
    Append,
    Seal,
    Delete,
}

pub(super) enum KeyOpState {
    InFlight,
    Succeeded,
    Failed(io::Error),
}

pub(super) struct KeyPipelineEntry {
    pub(super) op_token: u64,
    pub(super) kind: KeyOpKind,
    pub(super) state: KeyOpState,
    pub(super) meta_update: Option<PendingMetaUpdate>,
    pub(super) new_len: u64,
    pub(super) sync_token: Option<u64>,
    pub(super) is_durable_wait: bool,
    /// Newly allocated staging/owned extents attached to this entry when a
    /// write fails before being superseded or drained.
    pub(super) owned_blocks: ExtentList,
    pub(super) owned_units: Vec<UnitId>,
}

pub(super) struct KeyPipeline {
    pub(super) base_meta: Option<ChunkExtentMeta>,
    pub(super) entries: VecDeque<KeyPipelineEntry>,
}

impl KeyPipeline {
    pub(super) fn new(base_meta: Option<ChunkExtentMeta>) -> Self {
        Self {
            base_meta,
            entries: VecDeque::new(),
        }
    }

    pub(super) fn has_inflight(&self) -> bool {
        self.entries
            .iter()
            .any(|e| matches!(e.state, KeyOpState::InFlight))
    }
}

pub(super) struct PendingRmwAppend {
    pub(super) op_token: u64,
    pub(super) key: (u16, u32, ChunkId),
    pub(super) aligned_start: u64,
    pub(super) head: usize,
    pub(super) tail_rem: usize,
    pub(super) first_buf: AlignedBuf,
    pub(super) first_aligned_len: usize,
    pub(super) segments: Vec<(u64, Arc<AlignedBuf>, usize)>,
    pub(super) new_len: u64,
    pub(super) owned_units: Vec<UnitId>,
    pub(super) meta_update: PendingMetaUpdate,
}

pub(super) struct SingleUnalignedRead {
    pub(super) op_token: u64,
    pub(super) head: usize,
    pub(super) len: usize,
    pub(super) expected_crc: Option<u32>,
}

pub(super) struct MultiReadSpan {
    pub(super) dst_off: usize,
    pub(super) head: usize,
    pub(super) len: usize,
}

pub(super) struct MultiReadInflight {
    pub(super) op_token: u64,
    pub(super) out: Vec<u8>,
    pub(super) remaining: usize,
    pub(super) first_err: Option<io::Error>,
    pub(super) expected_crc: Option<u32>,
    pub(super) spans: FxHashMap<u64, MultiReadSpan>,
}

pub(super) enum MetaIoKind {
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
        covered_retired: RetiredExtents,
        staged_wal: VecDeque<PendingWalWrite>,
        had_full: bool,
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
    UnitDoorbell,
}

pub(super) struct WalBatchInflight {
    pub(super) batch_id: u64,
    pub(super) remaining_writes: usize,
    pub(super) covered_ops: Vec<AwaitingSyncOp>,
    pub(super) covered_bytes: u64,
    pub(super) covered_retired: RetiredExtents,
    pub(super) shard_seqs: Vec<(u16, u64)>,
    pub(super) need_post_sync: bool,
    pub(super) used_dsync: bool,
    pub(super) has_deferred_wal: bool,
    pub(super) failed_dsync_writes: Vec<PendingWalWrite>,
    pub(super) first_err: Option<io::Error>,
}

pub(super) struct CowInflight {
    pub(super) shard: u16,
    pub(super) manifest_write: (u64, Vec<u8>),
    pub(super) new_checkpoint_seq: u64,
    pub(super) remaining_page_writes: usize,
    pub(super) first_err: Option<io::Error>,
}

pub(super) fn clone_io_error(e: &io::Error) -> io::Error {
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
        if shard_count == 0 || !shard_count.is_power_of_two() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "shard_count must be a non-zero power of two",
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

        if shard_count == 0
            || !shard_count.is_power_of_two()
            || alloc_unit_bytes == 0
            || !alloc_unit_bytes.is_multiple_of(ALIGN)
        {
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

/// Flag bit indicating an optional 12-byte `(epoch: u64 LE, seq: u32 LE)` tail.
const FLAG_HAS_VERSION: u8 = 0x04;
/// Flag bit indicating an optional 1-byte `encoding_id: u8` tail.
const FLAG_HAS_ENCODING_ID: u8 = 0x08;
/// Reserved encoding ID sentinel (not valid for stored chunks).
pub(super) const ENCODING_ID_ANY: u8 = 0xFF;

/// Encode `ChunkExtentMeta` into compact little-endian bytes.
///
/// Flag byte 0/1 = fixed-unit (`extents: Vec<UnitId>`).
/// Flag byte 2/3 = variable 4 KiB extents (`block_extents: ExtentList`).
/// Optional tail layout: `[version 12B if 0x04][encoding_id 1B if 0x08]`.
pub fn encode_extent_meta(meta: &ChunkExtentMeta) -> Vec<u8> {
    let has_version = meta.version != (0, 0);
    let has_encoding = meta.encoding_id != 0;
    let ver_len = if has_version { 12 } else { 0 };
    let enc_len = if has_encoding { 1 } else { 0 };
    let tail_bits = (if has_version { FLAG_HAS_VERSION } else { 0 })
        | (if has_encoding {
            FLAG_HAS_ENCODING_ID
        } else {
            0
        });
    let mut out = if !meta.block_extents.is_empty() {
        let slice = meta.block_extents.as_slice();
        let mut buf = Vec::with_capacity(17 + slice.len() * 12 + ver_len + enc_len);
        buf.extend_from_slice(&meta.len.to_le_bytes());
        buf.push((if meta.sealed { 3 } else { 2 }) | tail_bits);
        buf.extend_from_slice(&meta.crc.to_le_bytes());
        buf.extend_from_slice(&(slice.len() as u32).to_le_bytes());
        for ext in slice {
            buf.extend_from_slice(&ext.offset_blocks.to_le_bytes());
            buf.extend_from_slice(&ext.len_blocks.to_le_bytes());
        }
        buf
    } else {
        let mut buf = Vec::with_capacity(17 + meta.extents.len() * 4 + ver_len + enc_len);
        buf.extend_from_slice(&meta.len.to_le_bytes());
        buf.push((if meta.sealed { 1 } else { 0 }) | tail_bits);
        buf.extend_from_slice(&meta.crc.to_le_bytes());
        buf.extend_from_slice(&(meta.extents.len() as u32).to_le_bytes());
        for &u in &meta.extents {
            buf.extend_from_slice(&u.to_le_bytes());
        }
        buf
    };
    if has_version {
        out.extend_from_slice(&meta.version.0.to_le_bytes());
        out.extend_from_slice(&meta.version.1.to_le_bytes());
    }
    if has_encoding {
        out.push(meta.encoding_id);
    }
    out
}

/// Decode `ChunkExtentMeta` from compact little-endian bytes.
pub fn decode_extent_meta(bytes: &[u8]) -> io::Result<ChunkExtentMeta> {
    if bytes.len() < 17 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "ChunkExtentMeta truncated",
        ));
    }
    let len = u64::from_le_bytes(bytes[0..8].try_into().unwrap());
    let flag = bytes[8];
    let has_version = (flag & FLAG_HAS_VERSION) != 0;
    let has_encoding = (flag & FLAG_HAS_ENCODING_ID) != 0;
    let kind_flag = flag & !(FLAG_HAS_VERSION | FLAG_HAS_ENCODING_ID);
    let ver_len = if has_version { 12 } else { 0 };
    let enc_len = if has_encoding { 1 } else { 0 };
    let tail_len = ver_len + enc_len;
    let crc = u32::from_le_bytes(bytes[9..13].try_into().unwrap());
    let ext_count = u32::from_le_bytes(bytes[13..17].try_into().unwrap()) as usize;
    let parse_tail = |body_end: usize| -> ((u64, u32), u8) {
        let version = if has_version {
            let epoch = u64::from_le_bytes(bytes[body_end..body_end + 8].try_into().unwrap());
            let seq = u32::from_le_bytes(bytes[body_end + 8..body_end + 12].try_into().unwrap());
            (epoch, seq)
        } else {
            (0, 0)
        };
        let encoding_id = if has_encoding {
            bytes[body_end + ver_len]
        } else {
            0
        };
        (version, encoding_id)
    };
    match kind_flag {
        0 | 1 => {
            let body_end = ext_count
                .checked_mul(4)
                .and_then(|n| n.checked_add(17))
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "ChunkExtentMeta ext_count overflow",
                    )
                })?;
            let expected = body_end.checked_add(tail_len).ok_or_else(|| {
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
            let (version, encoding_id) = parse_tail(body_end);
            Ok(ChunkExtentMeta {
                len,
                sealed: kind_flag == 1,
                crc,
                extents,
                block_extents: ExtentList::empty(),
                version,
                encoding_id,
            })
        }
        2 | 3 => {
            let body_end = ext_count
                .checked_mul(12)
                .and_then(|n| n.checked_add(17))
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "ChunkExtentMeta v2 ext_count overflow",
                    )
                })?;
            let expected = body_end.checked_add(tail_len).ok_or_else(|| {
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
            let mut block_extents = ExtentList::empty();
            for i in 0..ext_count {
                let off = 17 + i * 12;
                let offset_blocks = u64::from_le_bytes(bytes[off..off + 8].try_into().unwrap());
                let len_blocks = u32::from_le_bytes(bytes[off + 8..off + 12].try_into().unwrap());
                block_extents.push(Extent::new(offset_blocks, len_blocks));
            }
            let (version, encoding_id) = parse_tail(body_end);
            Ok(ChunkExtentMeta {
                len,
                sealed: kind_flag == 3,
                crc,
                extents: Vec::new(),
                block_extents,
                version,
                encoding_id,
            })
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid sealed flag: {flag}"),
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

/// Per-lane handle owning shards `{ s in 0..M | s % K == L }`, its own
/// `BlockDevice` fd, and its own lock-free `LaneUnitCache`.
pub struct LaneExtentStore {
    pub(super) lane: usize,
    pub(super) shard_ids: Vec<u16>,
    pub(super) shards: Vec<Option<ShardHandle>>,
    pub(super) index: FxHashMap<(u16, u32, ChunkId), ChunkExtentMeta>,
    pub(super) pool_keys: BTreeSet<(u32, ChunkId)>,
    pub(super) dev: BlockDevice,
    pub(super) unit_cache: LaneUnitCache,
    pub(super) zone_alloc: LaneZoneAllocator,
    pub(super) superblock: ExtentSuperblock,
    pub(super) data_offset: u64,
    pub(super) alloc_unit_bytes: u64,
    pub(super) dev_scratch: Vec<DevCompletion>,
    pub(super) read_fixed_copyout_ops: u64,
    pub(super) flush_policy: FlushPolicy,
    pub(super) dirty: bool,
    pub(super) last_sync: std::time::Instant,
    pub(super) tail_cache: FxHashMap<(u16, u32, ChunkId), TailBlock>,
    pub(super) tail_cache_slots: Vec<Option<(u16, u32, ChunkId)>>,
    pub(super) tail_cache_free: Vec<usize>,
    pub(super) tail_cache_hand: usize,
    pub(super) inflight_writes: FxHashMap<u64, PendingWrite>,
    pub(super) dev_to_op: FxHashMap<u64, u64>,
    pub(super) awaiting_sync: Vec<AwaitingSyncOp>,
    pub(super) sync_inflight: bool,
    pub(super) meta_ops: FxHashMap<u64, MetaIoKind>,
    pub(super) wal_batch: Option<WalBatchInflight>,
    pub(super) next_wal_batch_id: u64,
    pub(super) pending_wal_writes: VecDeque<PendingWalWrite>,
    pub(super) retired_pending: RetiredExtents,
    pub(super) retired_awaiting_sync: RetiredExtents,
    pub(super) cow_inflight: Option<CowInflight>,
    pub(super) last_cow_err: Option<io::Error>,
    pub(super) delayed_sync_errors: std::sync::atomic::AtomicU64,
    pub(super) delayed_sync_failed: std::sync::atomic::AtomicBool,
    pub(super) last_delayed_sync_err: Option<io::Error>,
    pub(super) unsynced_bytes: u64,
    pub(super) next_synth_token: u64,
    pub(super) staging: Option<StagingBatch>,
    pub(super) staging_reads: Vec<(u64, bytes::Bytes)>,
    pub(super) staging_buf_bytes: usize,
    pub(super) buf_pool_4k: Arc<crate::device::AlignedBufPool>,
    pub(super) buf_pool_64k: Arc<crate::device::AlignedBufPool>,
    pub(super) buf_pool_2m: Arc<crate::device::AlignedBufPool>,
    /// Whether `RWF_DSYNC` is supported for `MZWL` WAL writes on this device/fs.
    /// Automatically falls back to normal write + `PostWalSync` on `EINVAL`/`EOPNOTSUPP`.
    pub(super) wal_write_dsync: bool,
    pub(super) verify_read_crc: bool,
    pub(super) crc_mismatch_errors: Cell<u64>,
    pub(super) doorbell_armed: bool,
    pub(super) key_pipelines: FxHashMap<(u16, u32, ChunkId), KeyPipeline>,
    pub(super) rmw_reads: FxHashMap<u64, PendingRmwAppend>,
    pub(super) single_unaligned_reads: FxHashMap<u64, SingleUnalignedRead>,
    pub(super) multi_reads: FxHashMap<u64, MultiReadInflight>,
    pub(super) multi_dev_to_op: FxHashMap<u64, u64>,
    pub(super) crc_check_reads: FxHashMap<u64, u32>,
}

impl LaneExtentStore {
    pub fn lane(&self) -> usize {
        self.lane
    }

    pub fn set_flush_policy(&mut self, policy: FlushPolicy) {
        self.flush_policy = policy;
    }

    /// Enable or disable full-chunk CRC32 verification on read.
    pub fn set_verify_read_crc(&mut self, enable: bool) {
        self.verify_read_crc = enable;
    }

    /// Whether full-chunk CRC32 verification on read is enabled.
    pub fn verify_read_crc(&self) -> bool {
        self.verify_read_crc
    }

    /// Count of chunk CRC32 mismatches observed on read.
    pub fn crc_mismatch_errors(&self) -> u64 {
        self.crc_mismatch_errors.get()
    }

    /// Whether retired extents are currently gated behind a pending `DelayedDataSync`.
    pub fn has_retired_awaiting_sync(&self) -> bool {
        !self.retired_awaiting_sync.is_empty()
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
            max_bytes
        } else {
            bytes
        };
        if effective != self.staging_buf_bytes {
            self.staging_buf_bytes = effective;
            self.buf_pool_2m = crate::device::AlignedBufPool::new(effective, 8);
        }
        Ok(effective)
    }

    pub fn flush_policy(&self) -> FlushPolicy {
        self.flush_policy
    }

    pub fn io_counters(&self) -> crate::device::IoCounters {
        self.dev.io_counters()
    }

    pub fn io_enters_json(&self) -> String {
        self.dev.io_enters_json()
    }

    #[inline]
    pub(super) fn tail_cache_get(&mut self, key: &(u16, u32, ChunkId)) -> Option<&TailBlock> {
        let tb = self.tail_cache.get_mut(key)?;
        tb.referenced = true;
        Some(tb)
    }

    #[inline]
    pub(super) fn tail_cache_remove(&mut self, key: &(u16, u32, ChunkId)) {
        if let Some(tb) = self.tail_cache.remove(key) {
            if let Some(slot) = self.tail_cache_slots.get_mut(tb.slot) {
                *slot = None;
                self.tail_cache_free.push(tb.slot);
            }
        }
    }

    pub(super) fn tail_cache_insert(&mut self, key: (u16, u32, ChunkId), mut block: TailBlock) {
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

    pub fn standby_len(&self) -> usize {
        self.unit_cache.standby_len()
    }

    pub fn drain_standby(&mut self) {
        self.unit_cache.drain_grants();
    }

    /// Submit a non-blocking unit refill request to `UnitManager`.
    pub fn request_unit_refill(&mut self, want: usize) -> bool {
        self.unit_cache.request_refill(want)
    }

    pub fn shard_meta_used_bytes(&self, shard: u16) -> io::Result<u64> {
        self.shard(shard)?.allocated_bytes()
    }

    pub fn chunk_len_in_pool(&self, shard: u16, pool_id: u32, chunk_id: ChunkId) -> Option<u64> {
        self.index.get(&(shard, pool_id, chunk_id)).map(|m| m.len)
    }

    pub fn chunk_version_in_pool(
        &self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
    ) -> Option<(u64, u32)> {
        self.index
            .get(&(shard, pool_id, chunk_id))
            .map(|m| m.version)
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

    /// Whether any async read, write, staging, WAL, CoW, sync, pipeline, or
    /// retired extent work is currently pending or in flight on this store.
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
            || !self.retired_awaiting_sync.is_empty()
            || !self.key_pipelines.is_empty()
            || !self.rmw_reads.is_empty()
            || !self.single_unaligned_reads.is_empty()
            || !self.multi_reads.is_empty()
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

    /// Number of failed `DelayedDataSync` barriers or post-barrier WAL submits.
    pub fn delayed_sync_errors(&self) -> u64 {
        self.delayed_sync_errors
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Whether the most recent `DelayedDataSync` barrier failed.
    pub fn delayed_sync_failed(&self) -> bool {
        self.delayed_sync_failed
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Take the most recent `DelayedDataSync` error, if any.
    pub fn take_last_delayed_sync_err(&mut self) -> Option<io::Error> {
        self.last_delayed_sync_err.take()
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
