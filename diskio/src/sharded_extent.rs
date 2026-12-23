//! Persistent sharded fixed-unit extent store (`Phase 2`).
//!
//! Splits a single device/file into:
//! - A/B CRC32-protected `ExtentSuperblock`s at offsets `0` and `4096` (`MZEX`)
//! - `M` independent `redb` shard regions (`[meta_offset + s * shard_meta_len .. + shard_meta_len)`)
//! - A shared pool of `unit_count` fixed-size `alloc_unit_bytes` data units starting at `data_offset`
//!
//! Runtime lane assignment (`open_lanes(path, K)` where `K` divides `M`) assigns
//! shards `{ s in 0..M | s % K == L }` exclusively to lane `L`, each with its
//! own `BlockDevice` fd and lock-free `LaneUnitCache`.

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::os::unix::io::AsRawFd;
use std::path::Path;
use std::sync::Arc;

use redb::{Database, Durability, ReadableDatabase, ReadableTable, TableDefinition};

use crate::device::{BlockDevice, DeviceConfig, FlushPolicy, IoMode, ALIGN};
use crate::meta::backend::RegionBackend;
use crate::unit_manager::{
    DeviceClass, LaneUnitCache, OsDiscarder, UnitId, UnitManagerConfig, UnitManagerHandle,
};

/// 128-bit chunk identifier.
pub type ChunkId = u128;

/// Per-chunk extent metadata stored in each shard's `redb` `CHUNKS` table.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ChunkExtentMeta {
    pub len: u64,
    pub sealed: bool,
    pub crc: u32,
    pub extents: Vec<UnitId>,
}

pub const EXTENT_SB_MAGIC: [u8; 4] = *b"MZEX";
pub const EXTENT_SB_VERSION: u32 = 1;
pub const EXTENT_SB_A_OFFSET: u64 = 0;
pub const EXTENT_SB_B_OFFSET: u64 = 4096;
pub const EXTENT_META_OFFSET: u64 = 8192;
pub const EXTENT_SB_BLOCK_SIZE: usize = 4096;
const EXTENT_SB_ENCODED_LEN: usize = 51;

/// Per-shard `redb` metadata headroom threshold (90%).
const META_HEADROOM_NUM: u64 = 9;
const META_HEADROOM_DEN: u64 = 10;

/// Per-shard `redb` table mapping `chunk_id -> encoded ChunkExtentMeta` (pool 0).
const CHUNKS: TableDefinition<u128, &[u8]> = TableDefinition::new("chunks");
/// Per-shard `redb` table mapping `(pool_id, chunk_id) -> encoded ChunkExtentMeta` (non-zero pools).
const POOL_CHUNKS: TableDefinition<(u32, u128), &[u8]> = TableDefinition::new("pool_chunks");

/// Default `redb` page cache size per shard.
const DEFAULT_SHARD_CACHE_SIZE: usize = 1024 * 1024;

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
        if shard_meta_len < 64 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "shard_meta_len must be >= 64 KiB",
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
pub fn encode_extent_meta(meta: &ChunkExtentMeta) -> Vec<u8> {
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

/// Decode `ChunkExtentMeta` from compact little-endian bytes.
pub fn decode_extent_meta(bytes: &[u8]) -> io::Result<ChunkExtentMeta> {
    if bytes.len() < 17 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "ChunkExtentMeta truncated",
        ));
    }
    let len = u64::from_le_bytes(bytes[0..8].try_into().unwrap());
    let sealed = match bytes[8] {
        0 => false,
        1 => true,
        other => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid sealed flag: {other}"),
            ));
        }
    };
    let crc = u32::from_le_bytes(bytes[9..13].try_into().unwrap());
    let ext_count = u32::from_le_bytes(bytes[13..17].try_into().unwrap()) as usize;
    let expected = 17 + ext_count * 4;
    if bytes.len() != expected {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("ChunkExtentMeta length mismatch: got {}, expected {expected}", bytes.len()),
        ));
    }
    let mut extents = Vec::with_capacity(ext_count);
    for i in 0..ext_count {
        let off = 17 + i * 4;
        extents.push(u32::from_le_bytes(bytes[off..off + 4].try_into().unwrap()));
    }
    Ok(ChunkExtentMeta {
        len,
        sealed,
        crc,
        extents,
    })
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
/// Writes A/B `ExtentSuperblock`s and initializes `M` empty `redb` shard regions.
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
    } else {
        file.set_len(sb.total_bytes())?;
    }

    let sb_block = sb.encode_block();
    file.write_all_at(&sb_block, EXTENT_SB_A_OFFSET)?;
    file.write_all_at(&sb_block, EXTENT_SB_B_OFFSET)?;

    for s in 0..sb.shard_count {
        let base = sb.meta_offset + s as u64 * sb.shard_meta_len;
        let backend = RegionBackend::new_empty(Arc::clone(&file), base, sb.shard_meta_len)?;
        let db = Database::builder()
            .set_cache_size(DEFAULT_SHARD_CACHE_SIZE)
            .create_with_backend(backend)
            .map_err(map_db_err)?;
        let mut wtx = db.begin_write().map_err(map_err)?;
        wtx.set_durability(Durability::Immediate).map_err(map_err)?;
        {
            let _ = wtx.open_table(CHUNKS).map_err(map_err)?;
            let _ = wtx.open_table(POOL_CHUNKS).map_err(map_err)?;
        }
        wtx.commit().map_err(map_err)?;
        drop(db);
    }

    file.sync_all()?;
    Ok(sb)
}

struct ShardHandle {
    shard_id: u16,
    db: Database,
    file: Arc<File>,
    usable_cap: u64,
    trailer_offset: u64,
}

impl ShardHandle {
    fn open_checked(file: Arc<File>, sb: &ExtentSuperblock, shard_id: u16) -> io::Result<Self> {
        let base_offset = sb.meta_offset + shard_id as u64 * sb.shard_meta_len;
        let usable_cap = sb.shard_meta_len - 8;
        let trailer_offset = base_offset + usable_cap;
        let mut trailer = [0u8; 8];
        file.read_exact_at(&mut trailer, trailer_offset)?;
        if u64::from_le_bytes(trailer) == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("shard {shard_id} region is unformatted or zeroed"),
            ));
        }
        let backend =
            RegionBackend::open_existing(Arc::clone(&file), base_offset, sb.shard_meta_len)?;
        let db = Database::builder()
            .set_cache_size(DEFAULT_SHARD_CACHE_SIZE)
            .set_check_integrity_on_open(true)
            .create_with_backend(backend)
            .map_err(|e| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("shard {shard_id} integrity check failed on open: {e}"),
                )
            })?;
        Ok(Self {
            shard_id,
            db,
            file,
            usable_cap,
            trailer_offset,
        })
    }

    fn allocated_bytes(&self) -> io::Result<u64> {
        let mut buf = [0u8; 8];
        self.file.read_exact_at(&mut buf, self.trailer_offset)?;
        Ok(u64::from_le_bytes(buf))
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

    fn get_chunk(&self, chunk_id: ChunkId) -> io::Result<Option<ChunkExtentMeta>> {
        self.get_chunk_in_pool(0, chunk_id)
    }

    fn get_chunk_in_pool(
        &self,
        pool_id: u32,
        chunk_id: ChunkId,
    ) -> io::Result<Option<ChunkExtentMeta>> {
        let rtx = self.db.begin_read().map_err(map_err)?;
        if pool_id == 0 {
            let table = rtx.open_table(CHUNKS).map_err(map_err)?;
            let val = table.get(chunk_id).map_err(map_err)?;
            match val {
                Some(v) => Ok(Some(decode_extent_meta(v.value())?)),
                None => Ok(None),
            }
        } else {
            let table = match rtx.open_table(POOL_CHUNKS) {
                Ok(t) => t,
                Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
                Err(e) => return Err(map_err(e)),
            };
            let val = table.get((pool_id, chunk_id)).map_err(map_err)?;
            match val {
                Some(v) => Ok(Some(decode_extent_meta(v.value())?)),
                None => Ok(None),
            }
        }
    }

    fn put_chunk_in_pool(
        &self,
        pool_id: u32,
        chunk_id: ChunkId,
        meta: &ChunkExtentMeta,
        durability: Durability,
    ) -> io::Result<()> {
        let encoded = encode_extent_meta(meta);
        let mut wtx = self.db.begin_write().map_err(map_err)?;
        wtx.set_durability(durability).map_err(map_err)?;
        {
            if pool_id == 0 {
                let mut table = wtx.open_table(CHUNKS).map_err(map_err)?;
                table.insert(chunk_id, encoded.as_slice()).map_err(map_err)?;
            } else {
                let mut table = wtx.open_table(POOL_CHUNKS).map_err(map_err)?;
                table
                    .insert((pool_id, chunk_id), encoded.as_slice())
                    .map_err(map_err)?;
            }
        }
        wtx.commit().map_err(map_err)?;
        Ok(())
    }

    fn delete_chunk_in_pool(
        &self,
        pool_id: u32,
        chunk_id: ChunkId,
        durability: Durability,
    ) -> io::Result<Option<ChunkExtentMeta>> {
        let mut wtx = self.db.begin_write().map_err(map_err)?;
        wtx.set_durability(durability).map_err(map_err)?;
        let removed = if pool_id == 0 {
            let mut table = wtx.open_table(CHUNKS).map_err(map_err)?;
            let val = table.remove(chunk_id).map_err(map_err)?;
            match val {
                Some(v) => Some(decode_extent_meta(v.value())?),
                None => None,
            }
        } else {
            let mut table = wtx.open_table(POOL_CHUNKS).map_err(map_err)?;
            let val = table.remove((pool_id, chunk_id)).map_err(map_err)?;
            match val {
                Some(v) => Some(decode_extent_meta(v.value())?),
                None => None,
            }
        };
        wtx.commit().map_err(map_err)?;
        Ok(removed)
    }

    fn all_chunks_with_pools(&self) -> io::Result<Vec<(u32, ChunkId, ChunkExtentMeta)>> {
        let rtx = self.db.begin_read().map_err(map_err)?;
        let mut out = Vec::new();
        let table = rtx.open_table(CHUNKS).map_err(map_err)?;
        for item in table.iter().map_err(map_err)? {
            let (k, v) = item.map_err(map_err)?;
            out.push((0, k.value(), decode_extent_meta(v.value())?));
        }
        drop(table);
        match rtx.open_table(POOL_CHUNKS) {
            Ok(pool_table) => {
                for item in pool_table.iter().map_err(map_err)? {
                    let (k, v) = item.map_err(map_err)?;
                    let (pool_id, cid) = k.value();
                    out.push((pool_id, cid, decode_extent_meta(v.value())?));
                }
            }
            Err(redb::TableError::TableDoesNotExist(_)) => {}
            Err(e) => return Err(map_err(e)),
        }
        Ok(out)
    }

    #[allow(dead_code)]
    fn scan_all(&self) -> io::Result<Vec<(ChunkId, ChunkExtentMeta)>> {
        let rtx = self.db.begin_read().map_err(map_err)?;
        let table = rtx.open_table(CHUNKS).map_err(map_err)?;
        let mut out = Vec::new();
        for item in table.iter().map_err(map_err)? {
            let (k, v) = item.map_err(map_err)?;
            out.push((k.value(), decode_extent_meta(v.value())?));
        }
        Ok(out)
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
    let mut owners: Vec<Option<(u16, u32, ChunkId)>> = vec![None; sb.unit_count as usize];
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
                owners[unit as usize] = Some((shard.shard_id, pool_id, cid));
                referenced.push(unit);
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
    shards: HashMap<u16, ShardHandle>,
    index: HashMap<(u16, u32, ChunkId), ChunkExtentMeta>,
    dev: BlockDevice,
    unit_cache: LaneUnitCache,
    superblock: ExtentSuperblock,
    data_offset: u64,
    alloc_unit_bytes: u64,
    dev_scratch: Vec<crate::device::DevCompletion>,
    read_fixed_copyout_ops: u64,
    flush_policy: FlushPolicy,
    dirty: bool,
    last_sync: std::time::Instant,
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
                self.dirty = false;
                self.last_sync = std::time::Instant::now();
            }
        }
        Ok(())
    }

    fn redb_durability(&self) -> Durability {
        match self.flush_policy {
            FlushPolicy::Fsync => Durability::Immediate,
            FlushPolicy::Plp | FlushPolicy::Delayed | FlushPolicy::Durable { .. } => {
                Durability::None
            }
        }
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
        self.shard(shard)?.get_chunk(chunk_id)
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
        let durability = self.redb_durability();
        let sh = self.shard(shard)?;
        sh.check_headroom()?;
        if self.index.contains_key(&(shard, pool_id, chunk_id)) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "chunk already exists",
            ));
        }
        let meta = ChunkExtentMeta::default();
        sh.put_chunk_in_pool(pool_id, chunk_id, &meta, durability)?;
        if matches!(
            self.flush_policy,
            FlushPolicy::Delayed | FlushPolicy::Durable { .. }
        ) {
            self.dirty = true;
        }
        self.index.insert((shard, pool_id, chunk_id), meta);
        Ok(())
    }

    /// Offset-checked sequential append in pool 0 with strict
    /// `data_fsync -> redb commit` durability ordering.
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
    /// `data_fsync -> redb commit` durability ordering. Refuses with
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
            let sh = self.shard(shard)?;
            sh.check_headroom()?;
            sh.get_chunk_in_pool(pool_id, chunk_id)?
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
                } else {
                    let aligned_start = (dev_off / ALIGN) * ALIGN;
                    let head = (dev_off - aligned_start) as usize;
                    let aligned_len = (head + chunk_len).div_ceil(ALIGN as usize) * ALIGN as usize;
                    let mut block = vec![0u8; aligned_len];
                    if head > 0 || (head + chunk_len) < aligned_len {
                        self.sync_read_at(shard, &mut block, aligned_start)?;
                    }
                    block[head..head + chunk_len].copy_from_slice(slice);
                    self.sync_write_at(shard, aligned_start, &block)?;
                }

                let mut hasher = crc32fast::Hasher::new_with_initial(meta.crc);
                hasher.update(slice);
                meta.crc = hasher.finalize();

                cur_off += chunk_len as u64;
                meta.len = cur_off;
                cursor += chunk_len;
            }

            let durability = self.redb_durability();
            self.shard(shard)?
                .put_chunk_in_pool(pool_id, chunk_id, &meta, durability)?;
            if matches!(
            self.flush_policy,
            FlushPolicy::Delayed | FlushPolicy::Durable { .. }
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
    /// index (zero `redb` transactions on the hot path) in pool 0.
    pub fn read_range(
        &self,
        shard: u16,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> io::Result<Vec<u8>> {
        self.read_range_in_pool(shard, 0, chunk_id, offset, len)
    }

    /// O(1) range read across fixed-size extents from the lane-private RAM
    /// index (zero `redb` transactions on the hot path). Works even at `>= 90%`
    /// metadata headroom or `ENOSPC`.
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
        let unit_sz = self.alloc_unit_bytes;
        let mut cursor = 0usize;
        let mut cur_off = offset;

        while cursor < len {
            let ext_idx = (cur_off / unit_sz) as usize;
            let in_unit = cur_off % unit_sz;
            let unit = meta.extents[ext_idx];
            let chunk_len = ((unit_sz - in_unit) as usize).min(len - cursor);
            let dev_off = self.data_offset + unit as u64 * unit_sz + in_unit;

            self.sync_read_at(shard, &mut out[cursor..cursor + chunk_len], dev_off)?;
            cur_off += chunk_len as u64;
            cursor += chunk_len;
        }

        Ok(out)
    }

    /// Mark a chunk immutable (`data_fsync -> redb commit`) in pool 0.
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
                FlushPolicy::Plp => {}
                FlushPolicy::Delayed | FlushPolicy::Durable { .. } => {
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
                FlushPolicy::Plp => {
                    self.shard(shard)?.file.write_all_at(data, offset)?;
                }
                FlushPolicy::Delayed | FlushPolicy::Durable { .. } => {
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
            FlushPolicy::Plp => Ok(()),
            FlushPolicy::Delayed | FlushPolicy::Durable { .. } => {
                self.dirty = true;
                Ok(())
            }
        }
    }

    /// Mark a chunk immutable (`data_fsync -> redb commit`). Allowed even when
    /// metadata headroom is at `>= 90%`.
    pub fn seal_in_pool(&mut self, shard: u16, pool_id: u32, chunk_id: ChunkId) -> io::Result<()> {
        let mut meta = self
            .index
            .get(&(shard, pool_id, chunk_id))
            .cloned()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "chunk not found"))?;
        self.sync_data_for(shard)?;
        meta.sealed = true;
        let durability = self.redb_durability();
        self.shard(shard)?
            .put_chunk_in_pool(pool_id, chunk_id, &meta, durability)?;
        if matches!(
            self.flush_policy,
            FlushPolicy::Delayed | FlushPolicy::Durable { .. }
        ) {
            self.dirty = true;
        }
        self.index.insert((shard, pool_id, chunk_id), meta);
        Ok(())
    }

    /// Durably commit `DELETE` in `redb` (pool 0) BEFORE pushing freed
    /// `UnitId`s to `UnitManager` for async `discard_range` and reuse.
    pub fn delete(&mut self, shard: u16, chunk_id: ChunkId) -> io::Result<()> {
        self.delete_in_pool(shard, 0, chunk_id)
    }

    /// Durably commit `DELETE` in `redb` BEFORE pushing freed `UnitId`s to
    /// `UnitManager` for async `discard_range` and reuse. Allowed even when
    /// metadata headroom is at `>= 90%`.
    pub fn delete_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
    ) -> io::Result<()> {
        let durability = self.redb_durability();
        let removed = self
            .shard(shard)?
            .delete_chunk_in_pool(pool_id, chunk_id, durability)?
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "chunk not found"))?;
        if matches!(
            self.flush_policy,
            FlushPolicy::Delayed | FlushPolicy::Durable { .. }
        ) {
            self.dirty = true;
        }
        self.index.remove(&(shard, pool_id, chunk_id));
        if !removed.extents.is_empty() {
            let _ = self.unit_cache.release(removed.extents);
        }
        Ok(())
    }

    /// Whole-chunk put helper for `FsBackend`: replaces any existing chunk,
    /// writes payload sequentially (`data_fsync -> redb commit`), and seals it.
    pub fn put_whole(&mut self, shard: u16, chunk_id: ChunkId, data: &[u8]) -> io::Result<()> {
        self.put_whole_in_pool(shard, 0, chunk_id, data)
    }

    /// Whole-chunk put helper in `(shard, pool_id)`: replaces any existing
    /// chunk, writes payload sequentially (`data_fsync -> redb commit`), and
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
    /// index with zero `redb` transactions on the hot path).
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

    /// Flush the underlying block device when dirty or under `FlushPolicy::Fsync`.
    pub fn sync(&mut self) -> io::Result<()> {
        if self.dirty || self.flush_policy == FlushPolicy::Fsync {
            self.flush_file_data()?;
            self.dirty = false;
            self.last_sync = std::time::Instant::now();
        }
        Ok(())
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

    /// Whether any async read is currently in flight on this store's device.
    pub fn has_inflight_io(&self) -> bool {
        self.dev.has_inflight()
    }

    /// Submit an async aligned read for a single-unit range using `ReadFixed`
    /// (zero `redb` transactions on the hot path). Returns the device token.
    pub fn submit_read_range(
        &self,
        shard: u16,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> io::Result<Option<u64>> {
        let meta = match self.index.get(&(shard, 0, chunk_id)) {
            Some(m) => m,
            None => return Ok(None),
        };
        if offset.saturating_add(len as u64) > meta.len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "read beyond chunk length",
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
        let dev_off = self.data_offset + unit as u64 * unit_sz + in_unit;
        self.dev
            .submit_read_auto(dev_off, len, None)
            .map(Some)
            .map_err(|(e, _)| e)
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

    let standby_target = (sb.unit_count as usize / lane_count).clamp(1, 8);
    let (mgr, mut caches) = UnitManagerHandle::spawn(
        UnitManagerConfig {
            lane_count,
            unit_count: sb.unit_count,
            alloc_unit_bytes: sb.alloc_unit_bytes,
            data_offset: sb.data_offset,
            standby_target,
            ring_capacity: 256,
        },
        discarder,
        &referenced,
    );

    let mut per_lane: Vec<(Vec<u16>, HashMap<u16, ShardHandle>)> = (0..lane_count)
        .map(|_| (Vec::new(), HashMap::new()))
        .collect();
    for sh in all_shards {
        let lane = (sh.shard_id as usize) % lane_count;
        per_lane[lane].0.push(sh.shard_id);
        per_lane[lane].1.insert(sh.shard_id, sh);
    }

    let mut stores = Vec::with_capacity(lane_count);
    for (lane, (shard_ids, shards)) in per_lane.into_iter().enumerate() {
        let mut index = HashMap::new();
        for (&sid, sh) in &shards {
            for (pool_id, cid, meta) in sh.all_chunks_with_pools()? {
                index.insert((sid, pool_id, cid), meta);
            }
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
            superblock: sb.clone(),
            data_offset: sb.data_offset,
            alloc_unit_bytes: sb.alloc_unit_bytes,
            dev_scratch: Vec::new(),
            read_fixed_copyout_ops: 0,
            flush_policy: FlushPolicy::Fsync,
            dirty: false,
            last_sync: std::time::Instant::now(),
        });
    }

    Ok((mgr, stores))
}

fn map_err(err: impl std::error::Error + Send + Sync + 'static) -> io::Error {
    io::Error::other(err)
}

fn map_db_err(err: redb::DatabaseError) -> io::Error {
    io::Error::other(err)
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

        // Flip bytes inside shard 3's redb region.
        let shard3_base = sb.meta_offset + 3 * sb.shard_meta_len;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let mut buf = [0u8; 64];
        file.read_exact_at(&mut buf, shard3_base).unwrap();
        for b in &mut buf {
            *b ^= 0xFF;
        }
        file.write_all_at(&buf, shard3_base).unwrap();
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
        let sb = format_extent_store(&path, &cfg).expect("format");

        // Force shard 0's persisted logical length trailer to 91% of usable cap.
        let usable = sb.shard_meta_len - 8;
        let trailer = sb.meta_offset + usable;
        let over_90 = (usable * 91) / 100;

        {
            let (mgr, mut lanes) = open_lanes(&path, 1).expect("open");
            lanes[0].create(0, 77).expect("create before full");
            lanes[0].append(0, 77, 0, &vec![0x5Au8; 4096]).expect("append");

            let f = OpenOptions::new().write(true).open(&path).unwrap();
            f.write_all_at(&over_90.to_le_bytes(), trailer).unwrap();
            f.sync_all().unwrap();
            drop(f);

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
        };
        for s in [0u16, 1u16] {
            let sh = ShardHandle::open_checked(Arc::clone(&file), &sb, s).unwrap();
            sh.put_chunk_in_pool(0, 10 + s as ChunkId, &meta, Durability::Immediate)
                .unwrap();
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
            (1u16, 102u128, FlushPolicy::Plp, vec![0x22u8; 4096]),
            (2u16, 103u128, FlushPolicy::Delayed, vec![0x33u8; 4096]),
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
                    FlushPolicy::Fsync | FlushPolicy::Plp => {
                        assert!(!store.dirty, "dirty must be false for {policy:?}");
                    }
                    FlushPolicy::Delayed => {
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
}
