//! Recovery, integrity verification (`fsck_extent_store`), lane opening
//! (`open_lanes`), and WAL/CoW durability commit helpers for `LaneExtentStore`.

use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::os::unix::io::AsRawFd;
use std::path::Path;
use std::sync::Arc;

use morze_mdb::CowFlush;

use crate::device::{AlignedBuf, BlockDevice, DeviceConfig, FlushPolicy, IoMode};
use crate::extent_alloc::{HierarchicalBitmap, LaneZoneAllocator, ZoneKind, ZoneState, EXTENT_BLOCK_SIZE};
use crate::unit_manager::{OsDiscarder, UnitId, UnitManagerConfig, UnitManagerHandle};
use crate::FxHashMap;

use super::{
    clone_io_error, load_superblock, ChunkExtentMeta, ChunkId, CowInflight, ExtentSuperblock,
    LaneExtentStore, MetaIoKind, PendingMetaUpdate, PendingWalWrite, RetiredExtents, ShardHandle,
    DEFAULT_STAGING_BUF_BYTES, PACKED_THRESHOLD_BYTES, ALIGN,
};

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

    let shard_count = sb.shard_count as usize;
    let mut per_lane: Vec<(Vec<u16>, Vec<Option<ShardHandle>>)> = (0..lane_count)
        .map(|_| {
            (
                Vec::new(),
                std::iter::repeat_with(|| None).take(shard_count).collect(),
            )
        })
        .collect();
    for sh in all_shards {
        let sid = sh.shard_id;
        let lane = (sid as usize) % lane_count;
        per_lane[lane].0.push(sid);
        per_lane[lane].1[sid as usize] = Some(sh);
    }

    let zone_blocks = (sb.alloc_unit_bytes / EXTENT_BLOCK_SIZE) as u32;
    let packed_threshold_blocks = (PACKED_THRESHOLD_BYTES as u64 / EXTENT_BLOCK_SIZE) as u32;
    let mut stores = Vec::with_capacity(lane_count);
    for (lane, (shard_ids, mut shards)) in per_lane.into_iter().enumerate() {
        struct RecoveredZone {
            owner_shard: u16,
            all_packed: bool,
            cursor_blocks: u32,
            live_blocks: u32,
        }
        let mut index = FxHashMap::default();
        let mut pool_keys = std::collections::BTreeSet::new();
        let mut zone_alloc = LaneZoneAllocator::new(sb.alloc_unit_bytes);
        let mut restored_zones: FxHashMap<UnitId, RecoveredZone> = FxHashMap::default();
        for sh in shards.iter_mut().flatten() {
            let sid = sh.shard_id;
            for (pool_id, cid, meta) in sh.recovered_entries.drain(..) {
                for ext in meta.block_extents.as_slice() {
                    let mut cur = ext.offset_blocks;
                    let end = ext.end_blocks();
                    while cur < end {
                        let uid = (cur / zone_blocks as u64) as UnitId;
                        let zbase = uid as u64 * zone_blocks as u64;
                        let part_end = end.min(zbase + zone_blocks as u64);
                        let rel = (cur - zbase) as u32;
                        let part_len = (part_end - cur) as u32;
                        let rz = restored_zones.entry(uid).or_insert(RecoveredZone {
                            owner_shard: sid,
                            all_packed: true,
                            cursor_blocks: 0,
                            live_blocks: 0,
                        });
                        if part_len > packed_threshold_blocks {
                            rz.all_packed = false;
                        }
                        rz.cursor_blocks = rz.cursor_blocks.max(rel + part_len);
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
            cow_inflight: None,
            last_cow_err: None,
            unsynced_bytes: 0,
            next_synth_token: 1,
            staging: None,
            staging_reads: Vec::new(),
            staging_buf_bytes,
            buf_pool_4k: crate::device::AlignedBufPool::new(4096, 512),
            buf_pool_64k: crate::device::AlignedBufPool::new(65536, 256),
            buf_pool_2m: crate::device::AlignedBufPool::new(staging_buf_bytes, 8),
            wal_write_dsync: true,
        });
    }

    Ok((mgr, stores))
}

impl LaneExtentStore {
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

    pub(super) fn flush_shard_wal_sync(&mut self, shard: u16) -> io::Result<()> {
        // Flush any previously retained async WAL frames for this shard first
        // so WAL sequence order is strictly preserved.
        let mut remaining_wal = VecDeque::with_capacity(self.pending_wal_writes.len());
        while let Some(pw) = self.pending_wal_writes.pop_front() {
            if pw.shard == shard {
                let Some(sh) = self.shards.get_mut(shard as usize).and_then(|s| s.as_mut()) else {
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
                sh.mdb.commit_wal_flush(pw.seq);
                sh.wal_bytes_since_cow += pw.len as u64;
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
                morze_mdb::WalFlushPrep::Empty => sh.wal_dirty = false,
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
                        sh.wal_dirty = false;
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
        let Some(sh) = self.shards.get_mut(shard as usize).and_then(|s| s.as_mut()) else {
            return Ok(());
        };
        let dev_off = sh.base_offset + wf.dev_off;
        let len = wf.data.len() as u64;
        let res = if self.dev.attached() {
            sh.file
                .write_all_at(&wf.data, dev_off)
                .and_then(|()| sh.file.sync_data())
        } else {
            self.dev.write_all_sync(dev_off, &wf.data)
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

    pub(super) fn flush_shard_cow_sync(&mut self, shard: u16) -> io::Result<()> {
        let Some(sh) = self.shards.get_mut(shard as usize).and_then(|s| s.as_mut()) else {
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
        let res = (|| -> io::Result<()> {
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
            Ok(())
        })();
        if let Err(e) = res {
            sh.mdb.abort_cow_flush();
            return Err(e);
        }
        sh.mdb.complete_cow_flush(new_checkpoint_seq);
        sh.wal_bytes_since_cow = 0;
        Ok(())
    }

    pub(super) fn has_dirty_wal_shards(&self) -> bool {
        self.shards.iter().flatten().any(|sh| sh.wal_dirty) || !self.pending_wal_writes.is_empty()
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
        if let Err(e) = self.mdb_put_in_pool(mu.shard, mu.pool_id, mu.chunk_id, &mu.meta) {
            self.rollback_index_update(mu);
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
        let shard = self.cow_inflight.as_ref().map(|c| c.shard);
        eprintln!(
            "sharded_extent: lane {} CoW flush aborted (shard={shard:?}): {err}",
            self.lane
        );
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

    /// Submit pending WAL frames for all dirty shards onto the lane's async
    /// `io_uring` ring without dropping unsubmitted frames on error.
    /// Returns the `(shard, seq)` pairs of the WAL write SQEs submitted plus
    /// any error encountered (so callers can keep `wal_batch` installed until
    /// all already-submitted SQEs drain).
    pub(super) fn submit_pending_wal_writes(
        &mut self,
        use_dsync: bool,
        batch_id: u64,
    ) -> (Vec<(u16, u64)>, Option<io::Error>) {
        // First prepare any newly dirty shards into the retained queue so
        // frames are never dropped if `submit_write` fails partway through.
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
                    self.pending_wal_writes.push_back(PendingWalWrite {
                        shard: sid,
                        seq: wf.seq,
                        dev_off,
                        buf: Arc::new(abuf),
                        len,
                    });
                }
                morze_mdb::WalFlushPrep::Full => {
                    sh.wal_dirty = true;
                    let _ = self.maybe_start_cow_flush(sid);
                }
                morze_mdb::WalFlushPrep::Empty => {
                    if !self.pending_wal_writes.iter().any(|pw| pw.shard == sid) {
                        sh.wal_dirty = false;
                    }
                }
            }
        }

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
                            sh.wal_dirty = false;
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
