//! Recovery, integrity verification (`fsck_extent_store`), lane opening
//! (`open_lanes`), and WAL/CoW durability commit helpers for `LaneExtentStore`.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;

use morze_mdb::manifest::{Manifest, MANIFEST_A_OFFSET, MANIFEST_B_OFFSET};
use morze_mdb::page::{NodeKind, Page};
use morze_mdb::wal::{scan_wal, WalOp};
use morze_mdb::{CowFlush, Mdb, ShardLayout, EMPTY_PAGE, PAGE_SIZE as MDB_PAGE_SIZE};

use crate::device::{AlignedBuf, BlockDevice, DeviceConfig, FlushPolicy, IoMode};
use crate::extent_alloc::{
    HierarchicalBitmap, LaneZoneAllocator, ZoneKind, ZoneState, EXTENT_BLOCK_SIZE,
};
use crate::unit_manager::{OsDiscarder, UnitId, UnitManagerConfig, UnitManagerHandle};
use crate::FxHashMap;

use super::{
    clone_io_error, decode_chunk_key, decode_extent_meta, default_shard_count, encode_chunk_key,
    encode_extent_meta, load_superblock, shard_layout, ChunkExtentMeta, ChunkId, CowInflight,
    ExtentFormatConfig, ExtentSuperblock, LaneExtentStore, MetaIoKind, PendingMetaUpdate,
    PendingWalWrite, RetiredExtents, DEFAULT_STAGING_BUF_BYTES, EXTENT_SB_A_OFFSET,
    EXTENT_SB_B_OFFSET, META_HEADROOM_DEN, META_HEADROOM_NUM, PACKED_THRESHOLD_BYTES, ALIGN,
};

/// Format a brand-new sharded extent store on `path`.
///
/// Writes A/B `ExtentSuperblock`s and initializes `M` empty `morze-mdb` shard regions
/// (dual 4 KiB `MZMD` Manifests + zeroed `MZWL` delta WAL ring).
pub fn format_extent_store(path: &Path, cfg: &ExtentFormatConfig) -> io::Result<ExtentSuperblock> {
    reactor::assert_not_in_reactor_lane("format_extent_store");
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
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(!is_block)
        .truncate(false)
        .open(path)?;

    let total_bytes = sb.total_bytes();
    if is_block {
        let dev_len = file.metadata()?.len();
        if dev_len > 0 && dev_len < total_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("block device too small: {dev_len} < {total_bytes}"),
            ));
        }
    } else {
        file.set_len(total_bytes)?;
    }

    let sb_block = sb.encode_block();
    file.write_all_at(&sb_block, EXTENT_SB_A_OFFSET)?;
    file.write_all_at(&sb_block, EXTENT_SB_B_OFFSET)?;

    let layout = shard_layout(sb.shard_meta_len)?;
    let default_manifest = Manifest::default().encode();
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

pub(crate) struct ShardHandle {
    pub(super) shard_id: u16,
    pub(super) base_offset: u64,
    pub(super) layout: ShardLayout,
    pub(super) mdb: Mdb,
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
        file: &File,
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
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "shard {} B+tree page unexpectedly not cached in RAM on put",
                        self.shard_id
                    ),
                ));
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
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "shard {} B+tree page unexpectedly not cached in RAM on delete",
                        self.shard_id
                    ),
                ));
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
    shards: &[&ShardHandle],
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

/// Read every live chunk's payload across its extents and verify CRC32 matches `meta.crc`.
fn verify_chunk_crcs(
    file: &File,
    sb: &ExtentSuperblock,
    shards: &[ShardHandle],
) -> io::Result<()> {
    let unit_sz = sb.alloc_unit_bytes;
    let mut buf = Vec::new();
    for shard in shards {
        for (pool_id, cid, meta) in &shard.recovered_entries {
            if meta.len == 0 {
                if meta.crc != 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "chunk CRC32 mismatch in shard {} pool {pool_id} chunk {cid:#x}: expected {:#x}, got 0x0 (len=0)",
                            shard.shard_id, meta.crc
                        ),
                    ));
                }
                continue;
            }
            let mut hasher = crc32fast::Hasher::new();
            let mut remaining = meta.len;

            if !meta.block_extents.is_empty() {
                for ext in meta.block_extents.as_slice() {
                    if remaining == 0 {
                        break;
                    }
                    let take = remaining.min(ext.byte_len()) as usize;
                    if buf.len() < take {
                        buf.resize(take, 0);
                    }
                    let dev_off = sb.data_offset + ext.byte_offset();
                    file.read_exact_at(&mut buf[..take], dev_off)?;
                    hasher.update(&buf[..take]);
                    remaining -= take as u64;
                }
            } else {
                for &unit in &meta.extents {
                    if remaining == 0 {
                        break;
                    }
                    let take = remaining.min(unit_sz) as usize;
                    if buf.len() < take {
                        buf.resize(take, 0);
                    }
                    let dev_off = sb.data_offset + unit as u64 * unit_sz;
                    file.read_exact_at(&mut buf[..take], dev_off)?;
                    hasher.update(&buf[..take]);
                    remaining -= take as u64;
                }
            }

            if remaining != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "chunk extents shorter than length in shard {} pool {pool_id} chunk {cid:#x}: {remaining} bytes missing",
                        shard.shard_id
                    ),
                ));
            }
            let computed = hasher.finalize();
            if computed != meta.crc {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "chunk CRC32 mismatch in shard {} pool {pool_id} chunk {cid:#x}: expected {:#x}, computed {computed:#x}",
                        shard.shard_id, meta.crc
                    ),
                ));
            }
        }
    }
    Ok(())
}

/// Verify A/B superblocks, open all `M` shards with integrity check, check
/// disjoint `UnitId` ownership and bounds, and verify CRC32 of every live chunk.
pub fn fsck_extent_store(path: &Path) -> io::Result<ExtentFsckReport> {
    reactor::assert_not_in_reactor_lane("fsck_extent_store");
    let file = OpenOptions::new().read(true).open(path)?;
    let sb = load_superblock(&file)?;

    let mut shards = Vec::with_capacity(sb.shard_count as usize);
    for s in 0..sb.shard_count {
        shards.push(ShardHandle::open_checked(&file, &sb, s)?);
    }

    let shard_refs: Vec<&ShardHandle> = shards.iter().collect();
    let (referenced, chunk_count) = verify_and_collect_units(&sb, &shard_refs)?;
    verify_chunk_crcs(&file, &sb, &shards)?;
    let used_units = referenced.len() as u32;
    let free_units = sb.unit_count.saturating_sub(used_units);

    Ok(ExtentFsckReport {
        superblock: sb,
        chunk_count,
        used_units,
        free_units,
    })
}

/// Open a formatted sharded extent store across `lane_count` (`K`) lanes, where
/// `K > 0` and `K` divides `M`.
///
/// Opens all `M` shards with full integrity check, verifies disjoint `UnitId`
/// ownership, rebuilds the free list in `UnitManager`, and returns
/// `(UnitManagerHandle, Vec<LaneExtentStore>)`.
pub fn open_lanes(
    path: &Path,
    lane_count: usize,
) -> io::Result<(UnitManagerHandle, Vec<LaneExtentStore>)> {
    reactor::assert_not_in_reactor_lane("open_lanes");
    let file = OpenOptions::new().read(true).write(true).open(path)?;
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

    let mut all_shards: Vec<Option<ShardHandle>> = Vec::with_capacity(sb.shard_count as usize);
    for s in 0..sb.shard_count {
        all_shards.push(Some(ShardHandle::open_checked(&file, &sb, s)?));
    }
    drop(file);

    let shard_refs: Vec<&ShardHandle> = all_shards.iter().filter_map(|s| s.as_ref()).collect();
    let (referenced, _chunk_count) = verify_and_collect_units(&sb, &shard_refs)?;
    drop(shard_refs);

    let discard_file = OpenOptions::new().read(true).write(true).open(path)?;
    let is_block = discard_file
        .metadata()
        .map(|m| {
            use std::os::unix::fs::FileTypeExt;
            m.file_type().is_block_device()
        })
        .unwrap_or(false);
    struct OwnedOsDiscarder {
        _file: File,
        inner: OsDiscarder,
    }
    impl crate::unit_manager::Discarder for OwnedOsDiscarder {
        fn discard_range(&mut self, unit: UnitId, offset: u64, len: u64) -> io::Result<()> {
            self.inner.discard_range(unit, offset, len)
        }
    }
    use std::os::unix::io::AsRawFd;
    let discarder = Box::new(OwnedOsDiscarder {
        inner: OsDiscarder::new(discard_file.as_raw_fd(), device_class, is_block),
        _file: discard_file,
    });

    let standby_target = if lane_count == 1 {
        (sb.unit_count as usize).clamp(1, 512)
    } else {
        let min_standby = if (sb.unit_count as usize) >= lane_count * 2 {
            2
        } else {
            1
        };
        (sb.unit_count as usize / (lane_count * 4)).clamp(min_standby, 64)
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

    let mut stores = Vec::with_capacity(lane_count);
    for lane in 0..lane_count {
        let mut shard_ids = Vec::new();
        let mut shards: Vec<Option<ShardHandle>> = Vec::with_capacity(sb.shard_count as usize);
        shards.resize_with(sb.shard_count as usize, || None);
        let mut index: FxHashMap<(u16, u32, ChunkId), ChunkExtentMeta> = FxHashMap::default();
        let mut pool_keys: BTreeSet<(u32, ChunkId)> = BTreeSet::new();
        let zone_blocks = (sb.alloc_unit_bytes / EXTENT_BLOCK_SIZE) as u32;
        let mut zone_alloc = LaneZoneAllocator::new(sb.alloc_unit_bytes);
        struct RecoveredZone {
            owner_shard: u16,
            cursor_blocks: u32,
            live_blocks: u32,
            all_packed: bool,
        }
        let mut restored_zones: FxHashMap<UnitId, RecoveredZone> = FxHashMap::default();

        for s in 0..sb.shard_count {
            if (s as usize) % lane_count != lane {
                continue;
            }
            let sh = all_shards[s as usize].take().unwrap();
            let sid = sh.shard_id;
            shard_ids.push(sid);
            shards[sid as usize] = Some(sh);
        }

        for &sid in &shard_ids {
            let sh = shards[sid as usize].as_mut().unwrap();
            for (pool_id, cid, meta) in sh.recovered_entries.drain(..) {
                let is_packed_chunk = meta.len > 0
                    && meta.len.div_ceil(ALIGN) * ALIGN <= PACKED_THRESHOLD_BYTES as u64
                    && meta.block_extents.len() == 1;
                for ext in meta.block_extents.as_slice() {
                    let mut cur = ext.offset_blocks;
                    let end = ext.end_blocks();
                    while cur < end {
                        let uid = (cur / zone_blocks as u64) as UnitId;
                        let zbase = uid as u64 * zone_blocks as u64;
                        let part_end = end.min(zbase + zone_blocks as u64);
                        let rel_end = (part_end - zbase) as u32;
                        let part_len = (part_end - cur) as u32;
                        let rz = restored_zones.entry(uid).or_insert(RecoveredZone {
                            owner_shard: sid,
                            cursor_blocks: 0,
                            live_blocks: 0,
                            all_packed: true,
                        });
                        if !is_packed_chunk {
                            rz.all_packed = false;
                        }
                        if rel_end > rz.cursor_blocks {
                            rz.cursor_blocks = rel_end;
                        }
                        rz.live_blocks = rz.live_blocks.saturating_add(part_len);
                        cur = part_end;
                    }
                }
                index.insert((sid, pool_id, cid), meta);
                pool_keys.insert((pool_id, cid));
            }
            sh.recovered_entries.clear();
            sh.recovered_entries.shrink_to_fit();
        }
        let mut free_extent_bitmaps: FxHashMap<UnitId, (u16, HierarchicalBitmap)> =
            FxHashMap::default();
        let mut packed_zones: Vec<(UnitId, RecoveredZone)> = Vec::new();
        for (uid, rz) in restored_zones {
            if rz.all_packed {
                packed_zones.push((uid, rz));
            } else {
                free_extent_bitmaps.insert(
                    uid,
                    (rz.owner_shard, HierarchicalBitmap::new_all_free(zone_blocks)),
                );
            }
        }
        if !free_extent_bitmaps.is_empty() {
            for meta in index.values() {
                for ext in meta.block_extents.as_slice() {
                    let mut cur = ext.offset_blocks;
                    let end = ext.end_blocks();
                    while cur < end {
                        let uid = (cur / zone_blocks as u64) as UnitId;
                        let zbase = uid as u64 * zone_blocks as u64;
                        let part_end = end.min(zbase + zone_blocks as u64);
                        if let Some((_, bm)) = free_extent_bitmaps.get_mut(&uid) {
                            let rel = (cur - zbase) as u32;
                            let part_len = (part_end - cur) as u32;
                            bm.mark_used(rel, part_len);
                        }
                        cur = part_end;
                    }
                }
            }
        }
        for (uid, rz) in packed_zones {
            zone_alloc.restore_zone(ZoneState {
                unit_id: uid,
                owner_shard: rz.owner_shard,
                kind: ZoneKind::Packed,
                cursor_blocks: rz.cursor_blocks,
                live_blocks: rz.live_blocks,
                sealed: true,
                bitmap: None,
            });
        }
        for (uid, (owner_shard, bm)) in free_extent_bitmaps {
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
        let staging_buf_bytes = DEFAULT_STAGING_BUF_BYTES
            .min((sb.alloc_unit_bytes.min(usize::MAX as u64) as usize) & !(ALIGN as usize - 1))
            .max(PACKED_THRESHOLD_BYTES);
        stores.push(LaneExtentStore {
            lane,
            shard_ids,
            shards,
            index,
            pool_keys,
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
            tail_cache_slots: Vec::new(),
            tail_cache_free: Vec::new(),
            tail_cache_hand: 0,
            inflight_writes: FxHashMap::default(),
            dev_to_op: FxHashMap::default(),
            awaiting_sync: Vec::new(),
            sync_inflight: false,
            meta_ops: FxHashMap::default(),
            wal_batch: None,
            next_wal_batch_id: 1,
            pending_wal_writes: VecDeque::new(),
            retired_pending: RetiredExtents::default(),
            retired_awaiting_sync: RetiredExtents::default(),
            cow_inflight: None,
            last_cow_err: None,
            delayed_sync_errors: std::sync::atomic::AtomicU64::new(0),
            delayed_sync_failed: std::sync::atomic::AtomicBool::new(false),
            last_delayed_sync_err: None,
            unsynced_bytes: 0,
            next_synth_token: 1,
            staging: None,
            staging_reads: Vec::new(),
            staging_buf_bytes,
            buf_pool_4k: crate::device::AlignedBufPool::new(4096, 512),
            buf_pool_64k: crate::device::AlignedBufPool::new(65536, 256),
            buf_pool_2m: crate::device::AlignedBufPool::new(staging_buf_bytes, 8),
            wal_write_dsync: true,
            verify_read_crc: false,
            crc_mismatch_errors: Cell::new(0),
            doorbell_armed: false,
            key_pipelines: FxHashMap::default(),
            rmw_reads: FxHashMap::default(),
            single_unaligned_reads: FxHashMap::default(),
            multi_reads: FxHashMap::default(),
            multi_dev_to_op: FxHashMap::default(),
            crc_check_reads: FxHashMap::default(),
        });
    }

    Ok((mgr, stores))
}

impl LaneExtentStore {
    pub(super) fn flush_shard_wal_sync(&mut self, shard: u16) -> io::Result<()> {
        reactor::assert_not_in_reactor_lane("flush_shard_wal_sync");
        if self.dev.attached() {
            return Err(io::Error::from(io::ErrorKind::WouldBlock));
        }
        let mut remaining_wal = VecDeque::with_capacity(self.pending_wal_writes.len());
        while let Some(pw) = self.pending_wal_writes.pop_front() {
            if pw.shard == shard {
                let res = self
                    .dev
                    .write_all_sync(pw.dev_off, &pw.buf.as_slice()[..pw.len]);
                if let Err(e) = res {
                    remaining_wal.push_front(pw);
                    remaining_wal.extend(self.pending_wal_writes.drain(..));
                    self.pending_wal_writes = remaining_wal;
                    return Err(e);
                }
                if let Some(sh) = self.shards.get_mut(shard as usize).and_then(|s| s.as_mut()) {
                    sh.mdb.commit_wal_flush(pw.seq);
                    sh.wal_bytes_since_cow += pw.len as u64;
                }
            } else {
                remaining_wal.push_back(pw);
            }
        }
        self.pending_wal_writes = remaining_wal;

        let prep = {
            let Some(sh) = self.shards.get_mut(shard as usize).and_then(|s| s.as_mut()) else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("shard {shard} is not owned by lane {}", self.lane),
                ));
            };
            let prep = sh.mdb.prepare_wal_flush_checked();
            match prep {
                morze_mdb::WalFlushPrep::Empty => sh.wal_dirty = sh.mdb.has_pending_wal(),
                morze_mdb::WalFlushPrep::Full => sh.wal_dirty = true,
                morze_mdb::WalFlushPrep::Ready(_) => {}
            }
            prep
        };
        let wf = match prep {
            morze_mdb::WalFlushPrep::Ready(wf) => wf,
            morze_mdb::WalFlushPrep::Empty => return Ok(()),
            morze_mdb::WalFlushPrep::Full => {
                self.flush_shard_cow_sync(shard)?;
                let Some(sh) = self.shards.get_mut(shard as usize).and_then(|s| s.as_mut()) else {
                    return Ok(());
                };
                match sh.mdb.prepare_wal_flush_checked() {
                    morze_mdb::WalFlushPrep::Ready(wf) => wf,
                    morze_mdb::WalFlushPrep::Empty => {
                        sh.wal_dirty = sh.mdb.has_pending_wal();
                        return Ok(());
                    }
                    morze_mdb::WalFlushPrep::Full => {
                        sh.wal_dirty = true;
                        return Err(io::Error::new(
                            io::ErrorKind::StorageFull,
                            format!("shard {shard} WAL ring still full after CoW checkpoint"),
                        ));
                    }
                }
            }
        };
        let (dev_off, len) = {
            let Some(sh) = self.shards.get(shard as usize).and_then(|s| s.as_ref()) else {
                return Ok(());
            };
            (sh.base_offset + wf.dev_off, wf.data.len() as u64)
        };
        let res = self.dev.write_all_sync(dev_off, &wf.data);
        let needs_cow = {
            let Some(sh) = self.shards.get_mut(shard as usize).and_then(|s| s.as_mut()) else {
                return Ok(());
            };
            match res {
                Ok(()) => {
                    sh.mdb.commit_wal_flush(wf.seq);
                }
                Err(e) => {
                    sh.mdb.abort_wal_flush(wf.seq);
                    return Err(e);
                }
            }
            sh.wal_dirty = sh.mdb.has_pending_wal();
            sh.wal_bytes_since_cow += len;
            sh.needs_cow_flush()
        };
        if !self.has_dirty_wal_shards() {
            let retired = std::mem::take(&mut self.retired_pending);
            self.release_retired(retired);
        }
        if needs_cow {
            self.flush_shard_cow_sync(shard)?;
        }
        Ok(())
    }

    pub(super) fn flush_shard_cow_sync(&mut self, shard: u16) -> io::Result<()> {
        reactor::assert_not_in_reactor_lane("flush_shard_cow_sync");
        if self.dev.attached() {
            return Err(io::Error::from(io::ErrorKind::WouldBlock));
        }
        let (base_offset, cow_flush) = {
            let Some(sh) = self.shards.get_mut(shard as usize).and_then(|s| s.as_mut()) else {
                return Ok(());
            };
            let Some(cf) = sh.mdb.prepare_cow_flush()? else {
                return Ok(());
            };
            (sh.base_offset, cf)
        };
        let CowFlush {
            page_writes,
            manifest_write,
            new_checkpoint_seq,
        } = cow_flush;
        let res = (|| -> io::Result<()> {
            for (rel_off, bytes) in page_writes {
                self.dev.write_all_sync(base_offset + rel_off, &bytes)?;
            }
            self.dev.sync()?;
            self.dev
                .write_all_sync(base_offset + manifest_write.0, &manifest_write.1)?;
            Ok(())
        })();
        let Some(sh) = self.shards.get_mut(shard as usize).and_then(|s| s.as_mut()) else {
            return Ok(());
        };
        if let Err(e) = res {
            sh.mdb.abort_cow_flush();
            return Err(e);
        }
        sh.mdb.complete_cow_flush(new_checkpoint_seq);
        sh.wal_bytes_since_cow = 0;
        Ok(())
    }

    pub(super) fn has_dirty_wal_shards(&self) -> bool {
        self.shards
            .iter()
            .flatten()
            .any(|sh| sh.wal_dirty || sh.mdb.has_pending_wal())
            || !self.pending_wal_writes.is_empty()
    }

    pub(super) fn release_retired(&mut self, retired: RetiredExtents) {
        for blks in retired.block_extents {
            if !blks.is_empty() {
                self.zone_alloc.free_extents(&blks, &mut self.unit_cache);
            }
        }
        if !retired.legacy_units.is_empty() {
            let _ = self.unit_cache.release(retired.legacy_units);
        }
    }

    pub(super) fn apply_pending_meta_update(&mut self, mu: PendingMetaUpdate) -> io::Result<()> {
        let res = if mu.is_delete {
            self.mdb_delete_in_pool(mu.shard, mu.pool_id, mu.chunk_id)
                .map(|_| ())
        } else {
            self.mdb_put_in_pool(mu.shard, mu.pool_id, mu.chunk_id, &mu.meta)
        };
        if let Err(e) = res {
            if !mu.is_delete {
                self.rollback_index_update(mu);
            }
            return Err(e);
        }
        self.retired_pending.push_legacy(mu.old_legacy);
        self.retired_pending.push_blocks(mu.old_blocks);
        self.dirty = true;
        Ok(())
    }

    pub(super) fn rollback_index_update(&mut self, mu: PendingMetaUpdate) {
        let key = (mu.shard, mu.pool_id, mu.chunk_id);
        if self.index.get(&key) != Some(&mu.meta) {
            return;
        }
        match mu.prev_meta {
            Some(old) => {
                self.index_insert(key, old);
            }
            None => {
                self.index_remove(&key);
            }
        }
    }

    pub(super) fn abort_cow_inflight(&mut self, err: io::Error) {
        self.last_cow_err = Some(err);
        if let Some(cow) = self.cow_inflight.take() {
            if let Some(sh) = self
                .shards
                .get_mut(cow.shard as usize)
                .and_then(|s| s.as_mut())
            {
                sh.mdb.abort_cow_flush();
            }
        }
    }

    pub(super) fn copy_to_aligned_buf(&self, data: &[u8]) -> Arc<AlignedBuf> {
        let mut abuf = if data.len() == 4096 {
            self.buf_pool_4k.acquire(4096)
        } else if data.len() == 65536 {
            self.buf_pool_64k.acquire(65536)
        } else {
            unsafe { AlignedBuf::uninit(data.len()) }
        };
        abuf.as_mut_slice()[..data.len()].copy_from_slice(data);
        Arc::new(abuf)
    }

    pub(super) fn mdb_put_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        meta: &ChunkExtentMeta,
    ) -> io::Result<()> {
        self.shard_mut(shard)?
            .mdb_put_in_pool(pool_id, chunk_id, meta)
    }

    pub(super) fn mdb_delete_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
    ) -> io::Result<bool> {
        self.shard_mut(shard)?.mdb_delete_in_pool(pool_id, chunk_id)
    }

    /// Snapshot pending WAL frames for all dirty shards into `out` without
    /// submitting them yet. Returns `true` if any shard's WAL buffer was full.
    pub(super) fn prepare_wal_writes_into(
        &mut self,
        out: &mut VecDeque<PendingWalWrite>,
    ) -> bool {
        let mut had_full = false;
        for i in 0..self.shard_ids.len() {
            let sid = self.shard_ids[i];
            let Some(sh) = self.shards.get_mut(sid as usize).and_then(|s| s.as_mut()) else {
                continue;
            };
            match sh.mdb.prepare_wal_flush_checked() {
                morze_mdb::WalFlushPrep::Ready(wf) => {
                    let dev_off = sh.base_offset + wf.dev_off;
                    let len = wf.data.len();
                    let mut abuf = if len == 4096 {
                        self.buf_pool_4k.acquire(4096)
                    } else if len == 65536 {
                        self.buf_pool_64k.acquire(65536)
                    } else {
                        unsafe { AlignedBuf::uninit(len) }
                    };
                    abuf.as_mut_slice()[..len].copy_from_slice(&wf.data);
                    sh.wal_dirty = true;
                    out.push_back(PendingWalWrite {
                        shard: sid,
                        seq: wf.seq,
                        dev_off,
                        buf: Arc::new(abuf),
                        len,
                    });
                }
                morze_mdb::WalFlushPrep::Full => {
                    sh.wal_dirty = true;
                    had_full = true;
                    let _ = self.maybe_start_cow_flush(sid);
                }
                morze_mdb::WalFlushPrep::Empty => {
                    if !self.pending_wal_writes.iter().any(|pw| pw.shard == sid)
                        && !out.iter().any(|pw| pw.shard == sid)
                    {
                        sh.wal_dirty = sh.mdb.has_pending_wal();
                    }
                }
            }
        }
        had_full
    }

    /// Submit queued `self.pending_wal_writes` onto the lane's async ring.
    pub(super) fn submit_wal_queue(
        &mut self,
        use_dsync: bool,
        batch_id: u64,
    ) -> (Vec<(u16, u64)>, Option<io::Error>) {
        let mut submitted = Vec::new();
        while let Some(pw) = self.pending_wal_writes.pop_front() {
            let submit_res = if use_dsync {
                self.dev
                    .submit_write_dsync(pw.dev_off, Arc::clone(&pw.buf), pw.len)
            } else {
                self.dev
                    .submit_write(pw.dev_off, Arc::clone(&pw.buf), pw.len)
            };
            match submit_res {
                Ok(tok) => {
                    let shard = pw.shard;
                    let seq = pw.seq;
                    let retry = if use_dsync { Some(pw.clone()) } else { None };
                    self.meta_ops
                        .insert(tok, MetaIoKind::WalWrite { batch_id, retry });
                    let more_for_shard =
                        self.pending_wal_writes.iter().any(|p| p.shard == shard);
                    if let Some(sh) = self
                        .shards
                        .get_mut(shard as usize)
                        .and_then(|s| s.as_mut())
                    {
                        sh.wal_bytes_since_cow += pw.len as u64;
                        if !more_for_shard {
                            sh.wal_dirty = sh.mdb.has_pending_wal();
                        }
                    }
                    submitted.push((shard, seq));
                }
                Err(e) => {
                    let sid = pw.shard;
                    self.pending_wal_writes.push_front(pw);
                    if let Some(sh) = self.shards.get_mut(sid as usize).and_then(|s| s.as_mut()) {
                        sh.wal_dirty = true;
                    }
                    return (submitted, Some(e));
                }
            }
        }
        (submitted, None)
    }

    /// Submit pending WAL frames for all dirty shards onto the lane's async
    /// `io_uring` ring without dropping unsubmitted frames on error.
    pub(super) fn submit_pending_wal_writes(
        &mut self,
        use_dsync: bool,
        batch_id: u64,
    ) -> (Vec<(u16, u64)>, bool, Option<io::Error>) {
        let mut queue = std::mem::take(&mut self.pending_wal_writes);
        let had_full = self.prepare_wal_writes_into(&mut queue);
        self.pending_wal_writes = queue;
        let (submitted, err) = self.submit_wal_queue(use_dsync, batch_id);
        (submitted, had_full, err)
    }

    /// Start an async CoW B+tree checkpoint flush for `shard` on `io_uring`
    /// if no other CoW flush or sync barrier is currently in flight.
    pub(super) fn maybe_start_cow_flush(&mut self, shard: u16) -> io::Result<bool> {
        if self.cow_inflight.is_some() || self.sync_inflight {
            return Ok(false);
        }
        let Some(sh) = self.shards.get_mut(shard as usize).and_then(|s| s.as_mut()) else {
            return Ok(false);
        };
        let Some(CowFlush {
            page_writes,
            manifest_write,
            new_checkpoint_seq,
        }) = (match sh.mdb.prepare_cow_flush() {
            Ok(v) => v,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(false),
            Err(e) => return Err(e),
        })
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
                    if let Some(sh) = self.shards.get_mut(shard as usize).and_then(|s| s.as_mut()) {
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
                        if let Some(sh) =
                            self.shards.get_mut(shard as usize).and_then(|s| s.as_mut())
                        {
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
}
