//! Synchronous data-path and drain operations for `LaneExtentStore`.
//!
//! All methods in this module are intended for cold/offline/test callers outside
//! attached reactor lane threads. Every mutating or blocking method asserts it is
//! not running inside an attached reactor lane and returns `WouldBlock` when the
//! underlying `BlockDevice` is attached to a lane ring.

use std::io;

use crate::device::{FlushPolicy, ALIGN};
use crate::extent_alloc::ExtentList;
use crate::unit_manager::UnitId;

use super::{
    clone_io_error, ChunkExtentMeta, ChunkId, ExtentCompletion, LaneExtentStore, MetaIoKind,
    MultiReadInflight, MultiReadSpan, SingleUnalignedRead, TailBlock, PACKED_THRESHOLD_BYTES,
};

impl LaneExtentStore {
    /// Allocate a unit from a detached (non-lane) synchronous helper, briefly
    /// waiting for an in-flight `UnitManager` refill instead of spuriously
    /// returning `WouldBlock`.
    fn alloc_unit_detached(&mut self) -> io::Result<UnitId> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            match self.alloc_unit_no_spin() {
                Ok(u) => return Ok(u),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    if std::time::Instant::now() >= deadline {
                        return Err(e);
                    }
                    std::thread::yield_now();
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Create an empty chunk in `shard` (pool 0). Refuses with `StorageFull` if
    /// the shard's metadata allocation exceeds 90% of `shard_meta_len`.
    pub fn create(&mut self, shard: u16, chunk_id: ChunkId) -> io::Result<()> {
        self.create_in_pool(shard, 0, chunk_id)
    }

    /// Create an empty chunk in `(shard, pool_id)`. Refuses with `StorageFull`
    /// if the shard's metadata allocation exceeds 90% of `shard_meta_len`.
    pub fn create_in_pool(&mut self, shard: u16, pool_id: u32, chunk_id: ChunkId) -> io::Result<()> {
        reactor::assert_not_in_reactor_lane("LaneExtentStore::create_in_pool");
        if self.dev.attached() {
            return Err(io::Error::from(io::ErrorKind::WouldBlock));
        }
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
        self.index_insert((shard, pool_id, chunk_id), meta);
        self.tail_cache_remove(&(shard, pool_id, chunk_id));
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
        reactor::assert_not_in_reactor_lane("LaneExtentStore::append_in_pool");
        if self.dev.attached() {
            return Err(io::Error::from(io::ErrorKind::WouldBlock));
        }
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
                    let unit = self.alloc_unit_detached()?;
                    meta.extents.push(unit);
                    new_units.push(unit);
                }
                let unit = meta.extents[ext_idx];
                let chunk_len = ((unit_sz - in_unit) as usize).min(data.len() - cursor);
                let slice = &data[cursor..cursor + chunk_len];
                let dev_off = self.data_offset + unit as u64 * unit_sz + in_unit;

                if dev_off.is_multiple_of(ALIGN) && (chunk_len as u64).is_multiple_of(ALIGN) {
                    self.sync_write_at(dev_off, slice)?;
                    self.tail_cache_remove(&(shard, pool_id, chunk_id));
                } else {
                    let aligned_start = (dev_off / ALIGN) * ALIGN;
                    let head = (dev_off - aligned_start) as usize;
                    let align_sz = ALIGN as usize;
                    let aligned_len = (head + chunk_len).div_ceil(align_sz) * align_sz;
                    let mut block = vec![0u8; aligned_len];
                    if head > 0 {
                        let cached = self
                            .tail_cache_get(&(shard, pool_id, chunk_id))
                            .filter(|tb| tb.aligned_dev_off == aligned_start);
                        if let Some(tb) = cached {
                            let copy_len = head.min(tb.valid_len);
                            block[..copy_len].copy_from_slice(&tb.data[..copy_len]);
                        } else {
                            self.sync_read_at(&mut block[..align_sz], aligned_start)?;
                        }
                    }
                    block[head..head + chunk_len].copy_from_slice(slice);
                    self.sync_write_at(aligned_start, &block)?;
                    let total_end = head + chunk_len;
                    let tail_rem = total_end % align_sz;
                    if tail_rem == 0 {
                        self.tail_cache_remove(&(shard, pool_id, chunk_id));
                    } else {
                        let last_block_start = total_end - tail_rem;
                        let mut data_blk = [0u8; ALIGN as usize];
                        data_blk[..tail_rem]
                            .copy_from_slice(&block[last_block_start..total_end]);
                        self.tail_cache_insert(
                            (shard, pool_id, chunk_id),
                            TailBlock {
                                aligned_dev_off: aligned_start + last_block_start as u64,
                                valid_len: tail_rem,
                                data: data_blk,
                                slot: 0,
                                referenced: false,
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
            self.index_insert((shard, pool_id, chunk_id), meta.clone());
            Ok(meta.len)
        })();

        if res.is_err() && !new_units.is_empty() {
            let _ = self.unit_cache.release(new_units);
        }
        res
    }

    /// Read a byte range from a chunk in pool 0 (zero metadata disk I/O).
    pub fn read_range(
        &self,
        shard: u16,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> io::Result<Vec<u8>> {
        self.read_range_in_pool(shard, 0, chunk_id, offset, len)
    }

    /// Read a byte range from a chunk in `(shard, pool_id)` (zero metadata disk I/O).
    pub fn read_range_in_pool(
        &self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> io::Result<Vec<u8>> {
        reactor::assert_not_in_reactor_lane("LaneExtentStore::read_range_in_pool");
        if self.dev.attached() {
            return Err(io::Error::from(io::ErrorKind::WouldBlock));
        }
        let meta = self
            .index
            .get(&(shard, pool_id, chunk_id))
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "chunk not found"))?;
        if offset.saturating_add(len as u64) > meta.len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "read past end of chunk: offset={offset} len={len} chunk_len={}",
                    meta.len
                ),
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
                    self.read_dev_or_staging(&mut out[cursor..cursor + chunk_len], dev_off)?;
                    cur_off += chunk_len as u64;
                    cursor += chunk_len;
                }
                ext_base = ext_end;
            }
        } else {
            let unit_sz = self.alloc_unit_bytes;
            while cursor < len {
                let ext_idx = (cur_off / unit_sz) as usize;
                let in_unit = cur_off % unit_sz;
                let unit = meta.extents[ext_idx];
                let chunk_len = ((unit_sz - in_unit) as usize).min(len - cursor);
                let dev_off = self.data_offset + unit as u64 * unit_sz + in_unit;

                self.read_dev_or_staging(&mut out[cursor..cursor + chunk_len], dev_off)?;
                cur_off += chunk_len as u64;
                cursor += chunk_len;
            }
        }

        if self.verify_read_crc && offset == 0 && len as u64 == meta.len {
            let computed = crc32fast::hash(&out);
            if computed != meta.crc {
                self.crc_mismatch_errors
                    .set(self.crc_mismatch_errors.get() + 1);
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "chunk crc32 mismatch",
                ));
            }
        }

        Ok(out)
    }

    fn read_dev_or_staging(&self, dst: &mut [u8], dev_off: u64) -> io::Result<()> {
        if let Some(st) = &self.staging {
            let st_end = st.dev_off + st.len as u64;
            let req_end = dev_off + dst.len() as u64;
            if dev_off >= st.dev_off && req_end <= st_end {
                let rel = (dev_off - st.dev_off) as usize;
                dst.copy_from_slice(&st.buf.as_slice()[rel..rel + dst.len()]);
                return Ok(());
            }
            if dev_off < st_end && req_end > st.dev_off {
                self.sync_read_at(dst, dev_off)?;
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
        self.sync_read_at(dst, dev_off)
    }

    /// Mark a chunk immutable (`data_fsync -> morze-mdb WAL/CoW`) in pool 0.
    pub fn seal(&mut self, shard: u16, chunk_id: ChunkId) -> io::Result<()> {
        self.seal_in_pool(shard, 0, chunk_id)
    }

    pub(super) fn flush_file_data(&self) -> io::Result<()> {
        reactor::assert_not_in_reactor_lane("LaneExtentStore::flush_file_data");
        if self.dev.attached() {
            return Err(io::Error::from(io::ErrorKind::WouldBlock));
        }
        self.dev.sync()
    }

    fn sync_write_at(&mut self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.dev.write_all_sync(offset, data)?;
        if self.flush_policy == FlushPolicy::Fsync {
            self.dirty = false;
            self.last_sync = std::time::Instant::now();
        } else if matches!(
            self.flush_policy,
            FlushPolicy::Delayed { .. } | FlushPolicy::Durable { .. }
        ) {
            self.dirty = true;
        }
        Ok(())
    }

    fn sync_read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        self.dev.read_exact_at(buf, offset)
    }

    fn sync_data_for(&mut self) -> io::Result<()> {
        match self.flush_policy {
            FlushPolicy::Fsync => {
                self.dev.sync()?;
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
        reactor::assert_not_in_reactor_lane("LaneExtentStore::seal_in_pool");
        if self.dev.attached() {
            return Err(io::Error::from(io::ErrorKind::WouldBlock));
        }
        let mut meta = self
            .index
            .get(&(shard, pool_id, chunk_id))
            .cloned()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "chunk not found"))?;
        self.sync_data_for()?;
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
        self.index_insert((shard, pool_id, chunk_id), meta);
        self.tail_cache_remove(&(shard, pool_id, chunk_id));
        Ok(())
    }

    /// Remove a chunk from pool 0 in `mdb` and enqueue WAL flush before
    /// releasing freed extents.
    pub fn delete(&mut self, shard: u16, chunk_id: ChunkId) -> io::Result<()> {
        self.delete_in_pool(shard, 0, chunk_id)
    }

    /// Remove a chunk in `(shard, pool_id)` from `mdb` in RAM and defer extent
    /// retirement until the covering delete WAL frame completes. Allowed even
    /// when metadata headroom is at `>= 90%`.
    pub fn delete_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
    ) -> io::Result<()> {
        reactor::assert_not_in_reactor_lane("LaneExtentStore::delete_in_pool");
        if self.dev.attached() {
            return Err(io::Error::from(io::ErrorKind::WouldBlock));
        }
        if !self.index.contains_key(&(shard, pool_id, chunk_id)) {
            return Err(io::Error::new(io::ErrorKind::NotFound, "chunk not found"));
        }
        let _ = self.mdb_delete_in_pool(shard, pool_id, chunk_id)?;
        let removed = self
            .index_remove(&(shard, pool_id, chunk_id))
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "chunk not found"))?;
        self.tail_cache_remove(&(shard, pool_id, chunk_id));
        self.retired_pending.push_blocks(removed.block_extents);
        self.retired_pending.push_legacy(removed.extents);
        self.dirty = true;
        Ok(())
    }

    /// Whole-chunk put helper: replaces any existing chunk, writes payload
    /// sequentially (`data_fsync -> morze-mdb WAL/CoW`), and seals it.
    pub fn put_whole(&mut self, shard: u16, chunk_id: ChunkId, data: &[u8]) -> io::Result<()> {
        self.put_whole_in_pool(shard, 0, chunk_id, data)
    }

    /// Whole-chunk put helper in `(shard, pool_id)` with version `(0, 0)` and `encoding_id = 0`.
    pub fn put_whole_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        data: &[u8],
    ) -> io::Result<()> {
        self.put_whole_versioned_in_pool(shard, pool_id, chunk_id, (0, 0), 0, data)
    }

    /// Whole-chunk put helper in `(shard, pool_id)` with out-of-band version and encoding metadata.
    pub fn put_whole_versioned_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        version: (u64, u32),
        encoding_id: u8,
        data: &[u8],
    ) -> io::Result<()> {
        reactor::assert_not_in_reactor_lane("LaneExtentStore::put_whole_versioned_in_pool");
        if self.dev.attached() {
            return Err(io::Error::from(io::ErrorKind::WouldBlock));
        }
        if self.index.contains_key(&(shard, pool_id, chunk_id)) {
            self.delete_in_pool(shard, pool_id, chunk_id)?;
        }
        self.create_in_pool(shard, pool_id, chunk_id)?;
        if !data.is_empty() {
            self.append_in_pool(shard, pool_id, chunk_id, 0, data)?;
        }
        if version != (0, 0) || encoding_id != 0 {
            if let Some(meta) = self.index.get_mut(&(shard, pool_id, chunk_id)) {
                meta.version = version;
                meta.encoding_id = encoding_id;
            }
        }
        self.seal_in_pool(shard, pool_id, chunk_id)
    }

    /// Zero-copy metadata-only update of a chunk's `encoding_id`.
    /// Returns `Ok(false)` if the chunk does not exist on this lane.
    /// Preserves `len`, `sealed`, `crc`, `extents`, `block_extents`, and `version`.
    pub fn set_encoding_id(
        &mut self,
        pool_id: u32,
        chunk_id: ChunkId,
        encoding_id: u8,
    ) -> io::Result<bool> {
        reactor::assert_not_in_reactor_lane("LaneExtentStore::set_encoding_id");
        if self.dev.attached() {
            return Err(io::Error::from(io::ErrorKind::WouldBlock));
        }
        if encoding_id == super::ENCODING_ID_ANY {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "encoding_id 0xFF is reserved",
            ));
        }
        let Some(shard) = self
            .shard_ids
            .iter()
            .copied()
            .find(|&s| self.index.contains_key(&(s, pool_id, chunk_id)))
        else {
            return Ok(false);
        };
        self.shard(shard)?.check_headroom()?;
        let mut meta = self.index[&(shard, pool_id, chunk_id)].clone();
        if meta.encoding_id == encoding_id {
            return Ok(true);
        }
        meta.encoding_id = encoding_id;
        self.mdb_put_in_pool(shard, pool_id, chunk_id, &meta)?;
        if self.flush_policy == FlushPolicy::Fsync {
            self.flush_shard_wal_sync(shard)?;
        } else if matches!(
            self.flush_policy,
            FlushPolicy::Delayed { .. } | FlushPolicy::Durable { .. }
        ) {
            self.dirty = true;
        }
        self.index_insert((shard, pool_id, chunk_id), meta);
        Ok(true)
    }

    /// List `(chunk_id, encoding_id)` pairs in `pool_id` belonging to `pg_id`
    /// (modulo `pg_count`) across this lane's owned shards, optionally filtered
    /// by `encoding_filter`, strictly ascending by native `u128` `chunk_id > cursor`,
    /// and capped at `limit`.
    pub fn pool_list_pg(
        &self,
        pool_id: u32,
        pg_id: u64,
        pg_count: u64,
        encoding_filter: Option<u8>,
        cursor: ChunkId,
        limit: usize,
    ) -> io::Result<Vec<(ChunkId, u8)>> {
        if pg_count == 0 || !pg_count.is_power_of_two() || pg_id >= pg_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid pg_id={pg_id} for pg_count={pg_count}"),
            ));
        }
        if limit == 0 || cursor == ChunkId::MAX {
            return Ok(Vec::new());
        }
        let mut out = Vec::with_capacity(limit.min(64));
        for &(_, cid) in self.pool_keys.range((
            std::ops::Bound::Excluded((pool_id, cursor)),
            std::ops::Bound::Included((pool_id, ChunkId::MAX)),
        )) {
            if super::chunk_pg(cid, pg_count) != pg_id {
                continue;
            }
            let enc = self
                .shard_ids
                .iter()
                .find_map(|&s| self.index.get(&(s, pool_id, cid)).map(|m| m.encoding_id));
            let Some(enc_id) = enc else {
                continue;
            };
            if let Some(want) = encoding_filter {
                if enc_id != want {
                    continue;
                }
            }
            out.push((cid, enc_id));
            if out.len() >= limit {
                break;
            }
        }
        Ok(out)
    }

    /// Whole-chunk read helper using the lane-private RAM index.
    pub fn get_whole(&self, shard: u16, chunk_id: ChunkId) -> io::Result<Option<Vec<u8>>> {
        reactor::assert_not_in_reactor_lane("LaneExtentStore::get_whole");
        if self.dev.attached() {
            return Err(io::Error::from(io::ErrorKind::WouldBlock));
        }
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
        self.pool_keys
            .range((pool_id, cursor)..=(pool_id, ChunkId::MAX))
            .take(limit)
            .map(|&(_, cid)| cid)
            .collect()
    }

    /// List all chunk ids currently live in pool 0 across this lane's owned shards.
    pub fn list_all(&self) -> Vec<ChunkId> {
        self.pool_keys
            .range((0, 0)..=(0, ChunkId::MAX))
            .map(|&(_, cid)| cid)
            .collect()
    }

    /// Drain all pending `staging`, WAL, CoW, in-flight writes, pipelines,
    /// RMW head reads, `awaiting_sync`, and `sync_inflight` operations.
    pub fn quiesce(&mut self) -> io::Result<Vec<ExtentCompletion>> {
        reactor::assert_not_in_reactor_lane("LaneExtentStore::quiesce");
        if self.dev.attached() {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "quiesce called while device is attached",
            ));
        }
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
                || !self.retired_pending.is_empty()
                || !self.retired_awaiting_sync.is_empty())
                && !self.sync_inflight
                && self.wal_batch.is_none()
            {
                match self.dev.submit_sync() {
                    Ok(sync_token) => {
                        let covered_ops = std::mem::take(&mut self.awaiting_sync);
                        let covered_bytes = self.unsynced_bytes;
                        let mut covered_retired = std::mem::take(&mut self.retired_pending);
                        covered_retired.extend(std::mem::take(&mut self.retired_awaiting_sync));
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
                && self.staging_reads.is_empty()
                && self.inflight_writes.is_empty()
                && self.awaiting_sync.is_empty()
                && !self.sync_inflight
                && self.wal_batch.is_none()
                && self.cow_inflight.is_none()
                && self.meta_ops.is_empty()
                && !self.has_dirty_wal_shards()
                && self.retired_pending.is_empty()
                && self.retired_awaiting_sync.is_empty()
                && self.key_pipelines.is_empty()
                && self.rmw_reads.is_empty()
                && self.single_unaligned_reads.is_empty()
                && self.multi_reads.is_empty()
            {
                let cow_shard = self.shard_ids.iter().copied().find(|&sid| {
                    self.shards
                        .get(sid as usize)
                        .and_then(|s| s.as_ref())
                        .is_some_and(|sh| sh.needs_cow_flush())
                });
                if let Some(sid) = cow_shard {
                    if !self.maybe_start_cow_flush(sid)? {
                        if let Some(sh) = self.shards.get_mut(sid as usize).and_then(|s| s.as_mut())
                        {
                            sh.wal_bytes_since_cow = 0;
                        }
                    }
                    continue;
                }
                break;
            }
            if !self.inflight_writes.is_empty()
                || self.sync_inflight
                || !self.meta_ops.is_empty()
                || !self.rmw_reads.is_empty()
                || !self.single_unaligned_reads.is_empty()
                || !self.multi_reads.is_empty()
            {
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
        reactor::assert_not_in_reactor_lane("LaneExtentStore::sync");
        if self.dev.attached() {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "sync called while device is attached",
            ));
        }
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
            || !self.retired_awaiting_sync.is_empty()
            || !self.key_pipelines.is_empty()
            || !self.rmw_reads.is_empty()
            || !self.single_unaligned_reads.is_empty()
            || !self.multi_reads.is_empty()
        {
            let _ = self.quiesce()?;
        }
        let sids = self.shard_ids.clone();
        for sid in sids {
            if self
                .shards
                .get(sid as usize)
                .and_then(|s| s.as_ref())
                .is_some_and(|sh| sh.wal_bytes_since_cow > 0 || sh.mdb.has_pending_wal())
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

    /// Pick a sealed `Packed` zone on `shard` whose live ratio is strictly
    /// below `max_live_pct` for background straggler evacuation GC.
    pub fn gc_packed_candidate(&self, shard: u16, max_live_pct: u32) -> Option<UnitId> {
        self.zone_alloc.gc_candidate(shard, max_live_pct)
    }

    /// Bulk-allocate variable 4 KiB-aligned extents for a batch of chunk sizes.
    pub fn alloc_chunks_bulk(
        &mut self,
        shard: u16,
        byte_sizes: &[usize],
    ) -> io::Result<Vec<ExtentList>> {
        let _ = self.shard(shard)?;
        let align_sz = ALIGN as usize;
        let zone_blocks = self.zone_alloc.zone_blocks();
        let min_ext = (256 * 1024 / align_sz).max(1) as u32;
        let mut plan: Vec<(usize, u32)> = Vec::with_capacity(byte_sizes.len());
        for &size in byte_sizes {
            if size == 0 {
                plan.push((0, 0));
                continue;
            }
            let aligned_len = size
                .checked_add(align_sz - 1)
                .map(|v| (v / align_sz) * align_sz)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "size overflow"))?;
            let want_blocks = u32::try_from(aligned_len / align_sz).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "size exceeds u32 blocks")
            })?;
            plan.push((aligned_len, want_blocks));
        }

        let mut allocated: Vec<ExtentList> = Vec::with_capacity(byte_sizes.len());
        for (aligned_len, want_blocks) in plan {
            if aligned_len == 0 {
                allocated.push(ExtentList::empty());
                continue;
            }
            let res = if aligned_len <= PACKED_THRESHOLD_BYTES && want_blocks <= zone_blocks {
                self.zone_alloc
                    .alloc_packed(shard, want_blocks, &mut self.unit_cache)
                    .map(ExtentList::single)
            } else {
                self.zone_alloc
                    .allocate(shard, want_blocks, min_ext, &mut self.unit_cache)
            };
            match res {
                Ok(exts) => allocated.push(exts),
                Err(err) => {
                    for exts in allocated.drain(..) {
                        if !exts.is_empty() {
                            self.zone_alloc.free_extents(&exts, &mut self.unit_cache);
                        }
                    }
                    return Err(err);
                }
            }
        }
        Ok(allocated)
    }

    /// Release a batch of extent lists previously returned by [`Self::alloc_chunks_bulk`].
    pub fn free_extents_bulk(&mut self, lists: Vec<ExtentList>) {
        for exts in lists {
            if !exts.is_empty() {
                self.zone_alloc.free_extents(&exts, &mut self.unit_cache);
            }
        }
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

    fn resolve_read_spans(
        &self,
        meta: &ChunkExtentMeta,
        offset: u64,
        len: usize,
    ) -> io::Result<Vec<(u64, usize, usize)>> {
        let mut spans = Vec::new();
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
                    spans.push((dev_off, cursor, chunk_len));
                    cur_off += chunk_len as u64;
                    cursor += chunk_len;
                }
                ext_base = ext_end;
            }
        } else {
            let unit_sz = self.alloc_unit_bytes;
            while cursor < len {
                let ext_idx = (cur_off / unit_sz) as usize;
                let in_unit = cur_off % unit_sz;
                let unit = meta.extents[ext_idx];
                let chunk_len = ((unit_sz - in_unit) as usize).min(len - cursor);
                let dev_off = self.data_offset + unit as u64 * unit_sz + in_unit;
                spans.push((dev_off, cursor, chunk_len));
                cur_off += chunk_len as u64;
                cursor += chunk_len;
            }
        }
        if cursor != len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "read beyond extent list",
            ));
        }
        Ok(spans)
    }

    /// Submit an async aligned read for a single-extent/single-unit range in pool 0.
    pub fn submit_read_range(
        &mut self,
        shard: u16,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> io::Result<Option<u64>> {
        self.submit_read_range_in_pool(shard, 0, chunk_id, offset, len)
    }

    /// Submit an async aligned read for a single-extent/single-unit range in `pool_id`.
    pub fn submit_read_range_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> io::Result<Option<u64>> {
        let (meta_len, meta_crc, dev_off) = {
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
            (meta.len, meta.crc, dev_off)
        };
        if !dev_off.is_multiple_of(ALIGN) || !len.is_multiple_of(ALIGN as usize) {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "unaligned O_DIRECT read",
            ));
        }
        let check_crc = self.verify_read_crc && offset == 0 && len as u64 == meta_len;
        if let Some(st) = &self.staging {
            let st_end = st.dev_off + st.len as u64;
            let req_end = dev_off + len as u64;
            if dev_off < st_end && req_end > st.dev_off {
                if dev_off >= st.dev_off && req_end <= st_end {
                    let start = (dev_off - st.dev_off) as usize;
                    let data = bytes::Bytes::copy_from_slice(&st.buf.as_slice()[start..start + len]);
                    if check_crc && crc32fast::hash(&data) != meta_crc {
                        self.crc_mismatch_errors
                            .set(self.crc_mismatch_errors.get() + 1);
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "chunk crc32 mismatch",
                        ));
                    }
                    let tok = self.alloc_synth_token();
                    self.staging_reads.push((tok, data));
                    return Ok(Some(tok));
                }
                self.flush_staging()?;
                if let Some(st) = &self.staging {
                    let st_end = st.dev_off + st.len as u64;
                    if dev_off < st_end && req_end > st.dev_off {
                        return Err(io::Error::from(io::ErrorKind::WouldBlock));
                    }
                }
            }
        }
        let tok = self
            .dev
            .submit_read_auto(dev_off, len, None)
            .map_err(|(e, _)| e)?;
        if check_crc {
            self.crc_check_reads.insert(tok, meta_crc);
        }
        Ok(Some(tok))
    }

    /// Submit an async read for arbitrary unaligned offsets/lengths and
    /// multi-extent chunks in pool 0.
    pub fn submit_read_any(
        &mut self,
        shard: u16,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> io::Result<u64> {
        self.submit_read_any_in_pool(shard, 0, chunk_id, offset, len)
    }

    /// Submit an async read for arbitrary unaligned offsets/lengths and
    /// multi-extent chunks in `(shard, pool_id)`.
    pub fn submit_read_any_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> io::Result<u64> {
        let (meta_len, meta_crc, spans) = {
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
            if len == 0 {
                let check_crc = self.verify_read_crc && offset == 0 && meta.len == 0;
                if check_crc && meta.crc != 0 {
                    self.crc_mismatch_errors
                        .set(self.crc_mismatch_errors.get() + 1);
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "chunk crc32 mismatch",
                    ));
                }
                let tok = self.alloc_synth_token();
                self.staging_reads.push((tok, bytes::Bytes::new()));
                return Ok(tok);
            }
            let spans = self.resolve_read_spans(meta, offset, len)?;
            (meta.len, meta.crc, spans)
        };
        let expected_crc = if self.verify_read_crc && offset == 0 && len as u64 == meta_len {
            Some(meta_crc)
        } else {
            None
        };

        let overlaps_staging = self.staging.as_ref().is_some_and(|st| {
            let st_end = st.dev_off + st.len as u64;
            spans
                .iter()
                .any(|&(off, _, slen)| off < st_end && off + slen as u64 > st.dev_off)
        });
        if overlaps_staging {
            if let Some(st) = &self.staging {
                let st_end = st.dev_off + st.len as u64;
                if spans.len() == 1 {
                    let (dev_off, _, slen) = spans[0];
                    if dev_off >= st.dev_off && dev_off + slen as u64 <= st_end {
                        let start = (dev_off - st.dev_off) as usize;
                        let data =
                            bytes::Bytes::copy_from_slice(&st.buf.as_slice()[start..start + slen]);
                        if let Some(crc) = expected_crc {
                            if crc32fast::hash(&data) != crc {
                                self.crc_mismatch_errors
                                    .set(self.crc_mismatch_errors.get() + 1);
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    "chunk crc32 mismatch",
                                ));
                            }
                        }
                        let tok = self.alloc_synth_token();
                        self.staging_reads.push((tok, data));
                        return Ok(tok);
                    }
                }
            }
            self.flush_staging()?;
            if self.staging.is_some() {
                return Err(io::Error::from(io::ErrorKind::WouldBlock));
            }
        }

        let align_sz = ALIGN as usize;
        if spans.len() == 1 {
            let (dev_off, _, slen) = spans[0];
            let aligned_start = (dev_off / ALIGN) * ALIGN;
            let head = (dev_off - aligned_start) as usize;
            let aligned_len = (head + slen).div_ceil(align_sz) * align_sz;
            let dev_tok = self
                .dev
                .submit_read_auto(aligned_start, aligned_len, None)
                .map_err(|(e, _)| e)?;
            if head == 0 && aligned_len == slen {
                if let Some(crc) = expected_crc {
                    self.crc_check_reads.insert(dev_tok, crc);
                }
                return Ok(dev_tok);
            }
            self.single_unaligned_reads.insert(
                dev_tok,
                SingleUnalignedRead {
                    op_token: dev_tok,
                    head,
                    len: slen,
                    expected_crc,
                },
            );
            return Ok(dev_tok);
        }

        let op_token = self.alloc_synth_token();
        let mut inflight = MultiReadInflight {
            op_token,
            out: vec![0u8; len],
            remaining: spans.len(),
            first_err: None,
            expected_crc,
            spans: crate::FxHashMap::default(),
        };
        let mut submitted_tokens = Vec::with_capacity(spans.len());
        for (dev_off, dst_off, slen) in spans {
            let aligned_start = (dev_off / ALIGN) * ALIGN;
            let head = (dev_off - aligned_start) as usize;
            let aligned_len = (head + slen).div_ceil(align_sz) * align_sz;
            match self.dev.submit_read_auto(aligned_start, aligned_len, None) {
                Ok(dev_tok) => {
                    submitted_tokens.push(dev_tok);
                    self.multi_dev_to_op.insert(dev_tok, op_token);
                    inflight.spans.insert(
                        dev_tok,
                        MultiReadSpan {
                            dst_off,
                            head,
                            len: slen,
                        },
                    );
                }
                Err((e, _)) => {
                    if submitted_tokens.is_empty() {
                        return Err(e);
                    }
                    inflight.first_err = Some(clone_io_error(&e));
                    inflight.remaining = submitted_tokens.len();
                    self.multi_reads.insert(op_token, inflight);
                    return Err(e);
                }
            }
        }
        self.multi_reads.insert(op_token, inflight);
        Ok(op_token)
    }
}
