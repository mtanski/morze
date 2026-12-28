//! Sync and async data-path operations for `LaneExtentStore`.

use std::io;
use std::os::unix::fs::FileExt;
use std::sync::Arc;

use crate::device::{AlignedBuf, DevCompletion, FlushPolicy, ALIGN};
use crate::extent_alloc::ExtentList;
use crate::unit_manager::UnitId;

use super::{
    clone_io_error, AwaitingSyncOp, ChunkExtentMeta, ChunkId, ExtentCompletion, ExtentSubmit,
    LaneExtentStore, MetaIoKind, PendingMetaUpdate, PendingWrite, StagingBatch, StagingOp,
    TailBlock, WalBatchInflight, DURABLE_BATCH_CAP, PACKED_THRESHOLD_BYTES, SYNC_BYTES,
    SYNTHETIC_TOKEN_BIT,
};

impl LaneExtentStore {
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
                    let mut unit = self.unit_cache.try_alloc();
                    if unit.is_none() {
                        for _ in 0..1000 {
                            if self.unit_cache.in_flight_refill() == 0 {
                                break;
                            }
                            std::thread::yield_now();
                            unit = self.unit_cache.try_alloc();
                            if unit.is_some() {
                                break;
                            }
                        }
                    }
                    let unit = unit.ok_or_else(|| io::Error::from_raw_os_error(libc::ENOSPC))?;
                    meta.extents.push(unit);
                    new_units.push(unit);
                }
                let unit = meta.extents[ext_idx];
                let chunk_len = ((unit_sz - in_unit) as usize).min(data.len() - cursor);
                let slice = &data[cursor..cursor + chunk_len];
                let dev_off = self.data_offset + unit as u64 * unit_sz + in_unit;

                if dev_off.is_multiple_of(ALIGN) && (chunk_len as u64).is_multiple_of(ALIGN) {
                    self.sync_write_at(shard, dev_off, slice)?;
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
                            self.sync_read_at(shard, &mut block[..align_sz], aligned_start)?;
                        }
                    }
                    block[head..head + chunk_len].copy_from_slice(slice);
                    self.sync_write_at(shard, aligned_start, &block)?;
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
            Ok(meta.len)
        })();

        match res {
            Ok(new_len) => {
                self.index_insert((shard, pool_id, chunk_id), meta);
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

    pub(super) fn flush_file_data(&self) -> io::Result<()> {
        if self.dev.attached() {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "synchronous flush_file_data is unsupported while attached to a lane ring",
            ))
        } else {
            self.dev.sync()
        }
    }

    fn sync_write_at(&mut self, shard: u16, offset: u64, data: &[u8]) -> io::Result<()> {
        if self.dev.attached() {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "synchronous buffered write is unsupported while attached to a lane ring",
            ))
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

    fn sync_read_at(&self, _shard: u16, buf: &mut [u8], offset: u64) -> io::Result<()> {
        if self.dev.attached() {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "synchronous buffered read is unsupported while attached to a lane ring",
            ))
        } else {
            self.dev.read_exact_at(buf, offset)
        }
    }

    fn sync_data_for(&mut self, _shard: u16) -> io::Result<()> {
        match self.flush_policy {
            FlushPolicy::Fsync => {
                if self.dev.attached() {
                    return Err(io::Error::new(
                        io::ErrorKind::Unsupported,
                        "synchronous sync_data_for is unsupported while attached to a lane ring",
                    ));
                }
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
        self.index_insert((shard, pool_id, chunk_id), meta);
        self.tail_cache_remove(&(shard, pool_id, chunk_id));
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
    ///
    /// Under `FlushPolicy::Fsync | FlushPolicy::Durable { .. }`, parks an
    /// `AwaitingSyncOp` ticket until `data_sync -> WAL_write -> WAL_sync`
    /// completes so callers never ACK a delete while its WAL delta is RAM-only.
    pub fn submit_delete_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
    ) -> io::Result<ExtentSubmit> {
        self.delete_in_pool(shard, pool_id, chunk_id)?;
        Ok(match self.flush_policy {
            FlushPolicy::Fsync | FlushPolicy::Durable { .. } => {
                let tok = self.alloc_synth_token();
                self.awaiting_sync.push(AwaitingSyncOp {
                    token: tok,
                    new_len: 1,
                });
                ExtentSubmit::Pending(tok)
            }
            FlushPolicy::None | FlushPolicy::Delayed { .. } => ExtentSubmit::Done(Ok(1)),
        })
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
        if !self.index.contains_key(&(shard, pool_id, chunk_id)) {
            return Err(io::Error::new(io::ErrorKind::NotFound, "chunk not found"));
        }
        let _ = self.mdb_delete_in_pool(shard, pool_id, chunk_id)?;
        let removed = self
            .index_remove(&(shard, pool_id, chunk_id))
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "chunk not found"))?;
        self.tail_cache_remove(&(shard, pool_id, chunk_id));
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
                unsafe { AlignedBuf::uninit(aligned_len) }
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
                    .tail_cache_get(&key)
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
                self.tail_cache_remove(&key);
            } else {
                let last_block_start = total_end - tail_rem;
                let mut data_blk = [0u8; ALIGN as usize];
                data_blk[..tail_rem]
                    .copy_from_slice(&abuf.as_slice()[last_block_start..total_end]);
                self.tail_cache_insert(
                    key,
                    TailBlock {
                        aligned_dev_off: aligned_start + last_block_start as u64,
                        valid_len: tail_rem,
                        data: data_blk,
                        slot: 0,
                        referenced: false,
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
                                is_staging: false,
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
                is_staging: false,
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
                        is_staging: true,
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

    /// Bulk-allocate variable 4 KiB-aligned extents for a batch of chunk sizes.
    ///
    /// Small chunks (`<= PACKED_THRESHOLD_BYTES`) are placed in `ZoneKind::Packed`
    /// zones; larger chunks use `ZoneKind::FreeExtent`. On any error (such as
    /// `ENOSPC`), all previously allocated extents in the batch are rolled back
    /// atomically before returning the error.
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
            let want_blocks = u32::try_from(aligned_len / align_sz)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "size exceeds u32 blocks"))?;
            plan.push((aligned_len, want_blocks));
        }

        let mut allocated: Vec<ExtentList> = Vec::with_capacity(byte_sizes.len());
        for (aligned_len, want_blocks) in plan {
            if aligned_len == 0 {
                allocated.push(ExtentList::Empty);
                continue;
            }
            let res = if aligned_len <= PACKED_THRESHOLD_BYTES && want_blocks <= zone_blocks {
                self.zone_alloc
                    .alloc_packed(shard, want_blocks, &mut self.unit_cache)
                    .map(ExtentList::Single)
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
                if dev_off >= st.dev_off && req_end <= st_end {
                    let start = (dev_off - st.dev_off) as usize;
                    let data = bytes::Bytes::copy_from_slice(&st.buf.as_slice()[start..start + len]);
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
        self.dev
            .submit_read_auto(dev_off, len, None)
            .map(Some)
            .map_err(|(e, _)| e)
    }

    fn submit_empty_put(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        prev_meta: Option<ChunkExtentMeta>,
    ) -> io::Result<ExtentSubmit> {
        let key = (shard, pool_id, chunk_id);
        let meta = ChunkExtentMeta {
            len: 0,
            sealed: true,
            crc: 0,
            extents: Vec::new(),
            block_extents: ExtentList::Empty,
        };
        self.mdb_put_in_pool(shard, pool_id, chunk_id, &meta)?;
        self.index_insert(key, meta.clone());
        if let Some(old) = prev_meta {
            self.retired_pending.push_legacy(old.extents);
            self.retired_pending.push_blocks(old.block_extents);
        }
        if matches!(
            self.flush_policy,
            FlushPolicy::Delayed { .. } | FlushPolicy::Durable { .. } | FlushPolicy::Fsync
        ) {
            self.dirty = true;
        }
        Ok(match self.flush_policy {
            FlushPolicy::Fsync | FlushPolicy::Durable { .. } => {
                let tok = self.alloc_synth_token();
                self.awaiting_sync.push(AwaitingSyncOp {
                    token: tok,
                    new_len: 0,
                });
                ExtentSubmit::Pending(tok)
            }
            FlushPolicy::None | FlushPolicy::Delayed { .. } => ExtentSubmit::Done(Ok(0)),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn stage_packed_put(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        data_len: usize,
        aligned_len: usize,
        want_blocks: u32,
        prev_meta: Option<ChunkExtentMeta>,
        fill_and_crc: impl FnOnce(&mut [u8]) -> u32,
    ) -> io::Result<ExtentSubmit> {
        let key = (shard, pool_id, chunk_id);
        let ext = self
            .zone_alloc
            .alloc_packed(shard, want_blocks, &mut self.unit_cache)?;
        let dev_off = self.data_offset + ext.byte_offset();

        // Flush existing staging if non-contiguous or insufficient capacity.
        let need_flush = match &self.staging {
            Some(st) => {
                st.dev_off + st.len as u64 != dev_off
                    || st.len + aligned_len > self.staging_buf_bytes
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
                buf: self.buf_pool_2m.acquire(self.staging_buf_bytes),
                ops: Vec::with_capacity(32),
            });
        }

        let op_token = self.alloc_synth_token();
        let st = self.staging.as_mut().unwrap();
        let dst_start = st.len;
        let dst_slice = &mut st.buf.as_mut_slice()[dst_start..dst_start + aligned_len];
        let crc = fill_and_crc(&mut dst_slice[..data_len]);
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
            block_extents,
        };
        let old_legacy = prev_meta
            .as_ref()
            .map(|m| m.extents.clone())
            .unwrap_or_default();
        let old_blocks = prev_meta
            .as_ref()
            .map(|m| m.block_extents.clone())
            .unwrap_or_default();
        st.len += aligned_len;
        st.ops.push(StagingOp {
            token: op_token,
            new_len: data_len as u64,
            meta_update: Some(PendingMetaUpdate {
                shard,
                pool_id,
                chunk_id,
                meta: meta.clone(),
                prev_meta,
                old_legacy,
                old_blocks,
            }),
        });

        self.index_insert(key, meta);
        self.dirty = true;
        Ok(ExtentSubmit::Pending(op_token))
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
        let prev_meta = self.index.get(&key).cloned();
        self.tail_cache_remove(&key);

        if data_len == 0 {
            return self.submit_empty_put(shard, pool_id, chunk_id, prev_meta);
        }

        let align_sz = ALIGN as usize;
        let aligned_len = data_len.div_ceil(align_sz) * align_sz;
        let want_blocks = (aligned_len / align_sz) as u32;
        let zone_blocks = self.zone_alloc.zone_blocks();

        // Small write path: ZoneKind::Packed + 2 MiB coalesced staging buffer.
        if aligned_len <= PACKED_THRESHOLD_BYTES && want_blocks <= zone_blocks {
            return self.stage_packed_put(
                shard,
                pool_id,
                chunk_id,
                data_len,
                aligned_len,
                want_blocks,
                prev_meta,
                |dst| {
                    let mut hasher = crc32fast::Hasher::new();
                    let mut pos = 0usize;
                    for seg in segments {
                        let s = seg.as_ref();
                        if s.is_empty() {
                            continue;
                        }
                        hasher.update(s);
                        dst[pos..pos + s.len()].copy_from_slice(s);
                        pos += s.len();
                    }
                    hasher.finalize()
                },
            );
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
                unsafe { AlignedBuf::uninit(ext_aligned_len) }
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
        let old_legacy = prev_meta
            .as_ref()
            .map(|m| m.extents.clone())
            .unwrap_or_default();
        let old_blocks = prev_meta
            .as_ref()
            .map(|m| m.block_extents.clone())
            .unwrap_or_default();
        let meta_update = PendingMetaUpdate {
            shard,
            pool_id,
            chunk_id,
            meta: meta.clone(),
            prev_meta,
            old_legacy,
            old_blocks,
        };
        let op_token = self.submit_write_segments(
            write_segs,
            data_len as u64,
            block_extents,
            Vec::new(),
            Some(meta_update),
        )?;

        self.index_insert(key, meta);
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
        let key = (shard, pool_id, chunk_id);
        let prev_meta = self.index.get(&key).cloned();
        self.tail_cache_remove(&key);

        if data_len == 0 {
            return self.submit_empty_put(shard, pool_id, chunk_id, prev_meta);
        }

        let align_sz = ALIGN as usize;
        let aligned_len = data_len.div_ceil(align_sz) * align_sz;
        let zone_blocks = self.zone_alloc.zone_blocks();
        let want_blocks = (aligned_len / align_sz) as u32;

        // Small write path: coalesce directly into the 2 MiB staging buffer.
        if aligned_len <= PACKED_THRESHOLD_BYTES && want_blocks <= zone_blocks {
            return self.stage_packed_put(
                shard,
                pool_id,
                chunk_id,
                data_len,
                aligned_len,
                want_blocks,
                prev_meta,
                |dst| {
                    let crc = crc32fast::hash(data);
                    dst.copy_from_slice(data);
                    crc
                },
            );
        }

        let mut meta = ChunkExtentMeta::default();
        let (segments, new_units) =
            self.prepare_append_segments(shard, pool_id, chunk_id, 0, data, &mut meta)?;
        meta.sealed = true;
        self.tail_cache_remove(&key);
        let new_len = meta.len;
        let old_legacy = prev_meta
            .as_ref()
            .map(|m| m.extents.clone())
            .unwrap_or_default();
        let old_blocks = prev_meta
            .as_ref()
            .map(|m| m.block_extents.clone())
            .unwrap_or_default();
        let meta_update = PendingMetaUpdate {
            shard,
            pool_id,
            chunk_id,
            meta: meta.clone(),
            prev_meta,
            old_legacy,
            old_blocks,
        };
        let op_token = self.submit_write_segments(
            segments,
            new_len,
            ExtentList::Empty,
            new_units,
            Some(meta_update),
        )?;

        self.index_insert(key, meta);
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
        let prev_meta = self
            .index
            .get(&key)
            .cloned()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "chunk not found"))?;
        let mut meta = prev_meta.clone();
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
            prev_meta: Some(prev_meta),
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

        self.index_insert(key, meta);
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
        self.mdb_put_in_pool(shard, pool_id, chunk_id, &meta)?;
        self.tail_cache_remove(&key);
        self.index_insert(key, meta.clone());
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
                    let batch_id = self.next_wal_batch_id;
                    self.next_wal_batch_id = self.next_wal_batch_id.wrapping_add(1).max(1);
                    let (submitted, had_full, err) = self.submit_pending_wal_writes(false, batch_id);
                    if !submitted.is_empty() {
                        let covered_retired = std::mem::take(&mut self.retired_pending);
                        self.wal_batch = Some(WalBatchInflight {
                            batch_id,
                            remaining_writes: submitted.len(),
                            covered_ops: Vec::new(),
                            covered_bytes: 0,
                            covered_retired,
                            shard_seqs: submitted,
                            need_post_sync: false,
                            used_dsync: false,
                            has_deferred_wal: had_full,
                            failed_dsync_writes: Vec::new(),
                            first_err: err,
                        });
                    } else if let Some(e) = err {
                        return Err(e);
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
                    let candidate = self.shard_ids.iter().copied().find(|&sid| {
                        self.shards
                            .get(sid as usize)
                            .and_then(|s| s.as_ref())
                            .is_some_and(|sh| sh.needs_cow_flush())
                    });
                    if let Some(sid) = candidate {
                        let _ = self.maybe_start_cow_flush(sid)?;
                    }
                }
                return Ok(());
            }
            FlushPolicy::Delayed { max_ms } => {
                if self.has_dirty_wal_shards() {
                    let batch_id = self.next_wal_batch_id;
                    self.next_wal_batch_id = self.next_wal_batch_id.wrapping_add(1).max(1);
                    let (submitted, had_full, err) = self.submit_pending_wal_writes(false, batch_id);
                    if !submitted.is_empty() {
                        let covered_retired = std::mem::take(&mut self.retired_pending);
                        self.wal_batch = Some(WalBatchInflight {
                            batch_id,
                            remaining_writes: submitted.len(),
                            covered_ops: Vec::new(),
                            covered_bytes: 0,
                            covered_retired,
                            shard_seqs: submitted,
                            need_post_sync: false,
                            used_dsync: false,
                            has_deferred_wal: had_full,
                            failed_dsync_writes: Vec::new(),
                            first_err: err,
                        });
                    } else if let Some(e) = err {
                        return Err(e);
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
                    let candidate = self.shard_ids.iter().copied().find(|&sid| {
                        self.shards
                            .get(sid as usize)
                            .and_then(|s| s.as_ref())
                            .is_some_and(|sh| sh.needs_cow_flush())
                    });
                    if let Some(sid) = candidate {
                        let _ = self.maybe_start_cow_flush(sid)?;
                    }
                }
                return Ok(());
            }
            FlushPolicy::Durable { commit_ms } => {
                if self.cow_inflight.is_some() && self.has_dirty_wal_shards() {
                    return Ok(());
                }
                let has_work = !self.awaiting_sync.is_empty()
                    || self.has_dirty_wal_shards()
                    || self.dirty;
                let should_sync = has_work
                    && (self.awaiting_sync.len() >= DURABLE_BATCH_CAP
                        || self.last_sync.elapsed() >= std::time::Duration::from_millis(commit_ms));
                if !should_sync {
                    if self.cow_inflight.is_none() && self.awaiting_sync.is_empty() {
                        let candidate = self.shard_ids.iter().copied().find(|&sid| {
                            self.shards
                                .get(sid as usize)
                                .and_then(|s| s.as_ref())
                                .is_some_and(|sh| sh.needs_cow_flush())
                        });
                        if let Some(sid) = candidate {
                            let _ = self.maybe_start_cow_flush(sid)?;
                        }
                    }
                    return Ok(());
                }
            }
            FlushPolicy::Fsync => {
                if self.cow_inflight.is_some() && self.has_dirty_wal_shards() {
                    return Ok(());
                }
                let should_sync = !self.awaiting_sync.is_empty()
                    || ((self.dirty || self.has_dirty_wal_shards())
                        && self.inflight_writes.is_empty());
                if !should_sync {
                    if self.cow_inflight.is_none() && self.awaiting_sync.is_empty() {
                        let candidate = self.shard_ids.iter().copied().find(|&sid| {
                            self.shards
                                .get(sid as usize)
                                .and_then(|s| s.as_ref())
                                .is_some_and(|sh| sh.needs_cow_flush())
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

    fn commit_wal_seqs(&mut self, shard_seqs: Vec<(u16, u64)>) {
        for (shard, seq) in shard_seqs {
            if let Some(sh) = self.shards.get_mut(shard as usize).and_then(|s| s.as_mut()) {
                sh.mdb.commit_wal_flush(seq);
            }
        }
    }

    fn abort_wal_seqs(&mut self, shard_seqs: Vec<(u16, u64)>) {
        for (shard, seq) in shard_seqs {
            if let Some(sh) = self.shards.get_mut(shard as usize).and_then(|s| s.as_mut()) {
                sh.mdb.abort_wal_flush(seq);
                sh.wal_dirty = true;
            }
        }
    }

    pub(super) fn on_wal_batch_drained(&mut self, out: &mut Vec<ExtentCompletion>) {
        let Some(mut wb) = self.wal_batch.take() else {
            return;
        };
        if let Some(e) = wb.first_err {
            self.abort_wal_seqs(wb.shard_seqs);
            self.retired_pending.extend(wb.covered_retired);
            Self::emit_err_for_ops(out, wb.covered_ops, &e);
            return;
        }
        if !wb.failed_dsync_writes.is_empty() {
            let retries = std::mem::take(&mut wb.failed_dsync_writes);
            let mut resubmitted = 0usize;
            let mut retry_err = None;
            for pw in retries {
                match self
                    .dev
                    .submit_write(pw.dev_off, Arc::clone(&pw.buf), pw.len)
                {
                    Ok(tok) => {
                        self.meta_ops.insert(
                            tok,
                            MetaIoKind::WalWrite {
                                batch_id: wb.batch_id,
                                retry: None,
                            },
                        );
                        resubmitted += 1;
                    }
                    Err(e) => {
                        retry_err = Some(e);
                        break;
                    }
                }
            }
            if resubmitted > 0 {
                wb.remaining_writes = resubmitted;
                wb.used_dsync = false;
                wb.need_post_sync = retry_err.is_none();
                if let Some(e) = retry_err {
                    wb.first_err = Some(e);
                }
                self.wal_batch = Some(wb);
                return;
            }
            if let Some(e) = retry_err {
                self.abort_wal_seqs(wb.shard_seqs);
                self.retired_pending.extend(wb.covered_retired);
                Self::emit_err_for_ops(out, wb.covered_ops, &e);
                return;
            }
        }
        if !wb.need_post_sync {
            self.commit_wal_seqs(wb.shard_seqs);
            if wb.has_deferred_wal {
                // At least one shard's WAL was full (waiting on CoW flush)
                // when this batch was prepared. Defer ACKs and retired-extent
                // release until those WAL deltas are also durably written.
                self.retired_pending.extend(wb.covered_retired);
                let mut deferred = wb.covered_ops;
                deferred.append(&mut self.awaiting_sync);
                self.awaiting_sync = deferred;
                self.dirty = true;
            } else {
                self.release_retired(wb.covered_retired);
                Self::emit_ok_for_ops(out, wb.covered_ops);
                if wb.used_dsync {
                    self.unsynced_bytes = self.unsynced_bytes.saturating_sub(wb.covered_bytes);
                    self.last_sync = std::time::Instant::now();
                    if self.awaiting_sync.is_empty()
                        && !self.has_dirty_wal_shards()
                        && self.inflight_writes.is_empty()
                    {
                        self.dirty = false;
                    }
                }
            }
            if self.cow_inflight.is_none() {
                for i in 0..self.shard_ids.len() {
                    let sid = self.shard_ids[i];
                    let needs_cow = self
                        .shards
                        .get(sid as usize)
                        .and_then(|s| s.as_ref())
                        .is_some_and(|sh| sh.needs_cow_flush());
                    if needs_cow && matches!(self.maybe_start_cow_flush(sid), Ok(true)) {
                        break;
                    }
                }
            }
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
                        shard_seqs: wb.shard_seqs,
                        has_deferred_wal: wb.has_deferred_wal,
                    },
                );
            }
            Err(e) => {
                self.abort_wal_seqs(wb.shard_seqs);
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
        if let Some(err) = cow.first_err.take() {
            self.abort_cow_inflight(err);
            return;
        }
        match self.dev.submit_sync() {
            Ok(sync_token) => {
                self.sync_inflight = true;
                self.meta_ops
                    .insert(sync_token, MetaIoKind::CowPageSync { shard });
            }
            Err(e) => {
                self.abort_cow_inflight(e);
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
        if !self.staging_reads.is_empty() {
            for (token, data) in self.staging_reads.drain(..) {
                out.push(ExtentCompletion::Read {
                    token,
                    result: Ok(data),
                });
            }
        }
        let mut scratch = std::mem::take(&mut self.dev_scratch);
        self.dev.poll_completions_into(&mut scratch);
        let policy = self.flush_policy;
        let defer_writes = matches!(policy, FlushPolicy::Fsync | FlushPolicy::Durable { .. });
        let mut copyouts = 0u64;

        for c in scratch.drain(..) {
            match c {
                DevCompletion::Read { token, result } => {
                    let res = result.map(|mut buf| {
                        buf.detach_pool();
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
                            MetaIoKind::WalWrite { batch_id, retry } => {
                                if let Some(ref mut wb) = self.wal_batch {
                                    if wb.batch_id != batch_id {
                                        continue;
                                    }
                                    if let Err(e) = result {
                                        let unsupported_dsync = wb.used_dsync
                                            && matches!(
                                                e.raw_os_error(),
                                                Some(libc::EINVAL) | Some(libc::EOPNOTSUPP)
                                            );
                                        if unsupported_dsync {
                                            if let Some(pw) = retry {
                                                self.wal_write_dsync = false;
                                                wb.need_post_sync = true;
                                                wb.failed_dsync_writes.push(pw);
                                            } else if wb.first_err.is_none() {
                                                wb.first_err = Some(e);
                                            }
                                        } else if wb.first_err.is_none() {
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
                                        Err(e) => {
                                            self.abort_cow_inflight(e);
                                        }
                                    }
                                }
                                Err(e) => {
                                    self.abort_cow_inflight(e);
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
                            // Restore `self.index` BEFORE freeing newly allocated
                            // extents/units (reverse order so earliest prev_meta wins
                            // when multiple staging ops touched the same key).
                            for extra in pw.extra_ops.iter_mut().rev() {
                                if let Some(mu) = extra.meta_update.take() {
                                    if pw.is_staging && !mu.meta.block_extents.is_empty() {
                                        self.zone_alloc.free_extents(
                                            &mu.meta.block_extents,
                                            &mut self.unit_cache,
                                        );
                                    }
                                    self.rollback_index_update(mu);
                                }
                            }
                            if let Some(mu) = pw.meta_update {
                                if pw.is_staging && !mu.meta.block_extents.is_empty() {
                                    self.zone_alloc.free_extents(
                                        &mu.meta.block_extents,
                                        &mut self.unit_cache,
                                    );
                                }
                                self.rollback_index_update(mu);
                            }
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
                            let primary_err = if let Some(mu) = pw.meta_update {
                                let new_blocks = if pw.is_staging {
                                    mu.meta.block_extents.clone()
                                } else {
                                    ExtentList::Empty
                                };
                                match self.apply_pending_meta_update(mu) {
                                    Ok(()) => None,
                                    Err(e) => {
                                        if pw.is_staging && !new_blocks.is_empty() {
                                            self.zone_alloc
                                                .free_extents(&new_blocks, &mut self.unit_cache);
                                        }
                                        if !pw.owned_blocks.is_empty() {
                                            self.zone_alloc.free_extents(
                                                &pw.owned_blocks,
                                                &mut self.unit_cache,
                                            );
                                        }
                                        if !pw.owned_units.is_empty() {
                                            let _ = self.unit_cache.release(std::mem::take(
                                                &mut pw.owned_units,
                                            ));
                                        }
                                        Some(e)
                                    }
                                }
                            } else {
                                None
                            };
                            let mut extra_errs = Vec::new();
                            for extra in &mut pw.extra_ops {
                                let err = if let Some(mu) = extra.meta_update.take() {
                                    let new_blocks = if pw.is_staging {
                                        mu.meta.block_extents.clone()
                                    } else {
                                        ExtentList::Empty
                                    };
                                    match self.apply_pending_meta_update(mu) {
                                        Ok(()) => None,
                                        Err(e) => {
                                            if pw.is_staging && !new_blocks.is_empty() {
                                                self.zone_alloc.free_extents(
                                                    &new_blocks,
                                                    &mut self.unit_cache,
                                                );
                                            }
                                            Some(e)
                                        }
                                    }
                                } else {
                                    None
                                };
                                extra_errs.push(err);
                            }
                            if defer_writes {
                                match primary_err {
                                    Some(e) => out.push(ExtentCompletion::Write {
                                        token: op_token,
                                        result: Err(e),
                                    }),
                                    None => self.awaiting_sync.push(AwaitingSyncOp {
                                        token: op_token,
                                        new_len: pw.new_len,
                                    }),
                                }
                                for (extra, err) in pw.extra_ops.into_iter().zip(extra_errs) {
                                    match err {
                                        Some(e) => out.push(ExtentCompletion::Write {
                                            token: extra.token,
                                            result: Err(e),
                                        }),
                                        None => self.awaiting_sync.push(AwaitingSyncOp {
                                            token: extra.token,
                                            new_len: extra.new_len,
                                        }),
                                    }
                                }
                            } else {
                                if matches!(policy, FlushPolicy::Delayed { .. }) {
                                    self.unsynced_bytes += pw.aligned_bytes;
                                } else {
                                    // Do NOT reset `self.last_sync` under `None`:
                                    // resetting on every write CQE starves timers.
                                    self.unsynced_bytes = 0;
                                }
                                match primary_err {
                                    Some(e) => out.push(ExtentCompletion::Write {
                                        token: op_token,
                                        result: Err(e),
                                    }),
                                    None => out.push(ExtentCompletion::Write {
                                        token: op_token,
                                        result: Ok(pw.new_len),
                                    }),
                                }
                                for (extra, err) in pw.extra_ops.into_iter().zip(extra_errs) {
                                    match err {
                                        Some(e) => out.push(ExtentCompletion::Write {
                                            token: extra.token,
                                            result: Err(e),
                                        }),
                                        None => out.push(ExtentCompletion::Write {
                                            token: extra.token,
                                            result: Ok(extra.new_len),
                                        }),
                                    }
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
                                let use_dsync = self.wal_write_dsync
                                    && matches!(self.flush_policy, FlushPolicy::Durable { .. });
                                let batch_id = self.next_wal_batch_id;
                                self.next_wal_batch_id =
                                    self.next_wal_batch_id.wrapping_add(1).max(1);
                                let (submitted, had_full, err) =
                                    self.submit_pending_wal_writes(use_dsync, batch_id);
                                if !submitted.is_empty() {
                                    self.wal_batch = Some(WalBatchInflight {
                                        batch_id,
                                        remaining_writes: submitted.len(),
                                        covered_ops,
                                        covered_bytes,
                                        covered_retired,
                                        shard_seqs: submitted,
                                        need_post_sync: !use_dsync,
                                        used_dsync: use_dsync,
                                        has_deferred_wal: had_full,
                                        failed_dsync_writes: Vec::new(),
                                        first_err: err,
                                    });
                                } else if let Some(e) = err {
                                    self.retired_pending.extend(covered_retired);
                                    Self::emit_err_for_ops(out, covered_ops, &e);
                                } else if had_full || self.has_dirty_wal_shards() {
                                    // Never ACK durable ops or release retired extents
                                    // while a shard's WAL delta is still RAM-only.
                                    self.retired_pending.extend(covered_retired);
                                    let mut deferred = covered_ops;
                                    deferred.append(&mut self.awaiting_sync);
                                    self.awaiting_sync = deferred;
                                    self.dirty = true;
                                } else {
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
                            shard_seqs,
                            has_deferred_wal,
                        } => match result {
                            Ok(()) => {
                                self.commit_wal_seqs(shard_seqs);
                                if has_deferred_wal {
                                    self.retired_pending.extend(covered_retired);
                                    let mut deferred = covered_ops;
                                    deferred.append(&mut self.awaiting_sync);
                                    self.awaiting_sync = deferred;
                                    self.dirty = true;
                                } else {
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
                            }
                            Err(e) => {
                                self.abort_wal_seqs(shard_seqs);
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
                            } else {
                                // Back off on error to avoid tight-looping `DelayedDataSync`.
                                self.last_sync = std::time::Instant::now();
                            }
                        }
                        MetaIoKind::CowPageSync { shard } => match result {
                            Ok(()) => {
                                if let Some(ref cow) = self.cow_inflight {
                                    if let Some(sh) =
                                        self.shards.get(shard as usize).and_then(|s| s.as_ref())
                                    {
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
                                            Err(e) => {
                                                self.abort_cow_inflight(e);
                                            }
                                        }
                                    } else {
                                        self.abort_cow_inflight(io::Error::new(
                                            io::ErrorKind::InvalidInput,
                                            format!(
                                                "shard {shard} missing during CowPageSync"
                                            ),
                                        ));
                                    }
                                }
                            }
                            Err(e) => {
                                self.abort_cow_inflight(e);
                            }
                        },
                        MetaIoKind::CowManifestSync {
                            shard,
                            new_checkpoint_seq,
                        } => match result {
                            Ok(()) => {
                                if let Some(sh) =
                                    self.shards.get_mut(shard as usize).and_then(|s| s.as_mut())
                                {
                                    sh.mdb.complete_cow_flush(new_checkpoint_seq);
                                    sh.wal_bytes_since_cow = 0;
                                }
                                self.cow_inflight = None;
                            }
                            Err(e) => {
                                self.abort_cow_inflight(e);
                            }
                        },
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
                && self.staging_reads.is_empty()
                && self.inflight_writes.is_empty()
                && self.awaiting_sync.is_empty()
                && !self.sync_inflight
                && self.wal_batch.is_none()
                && self.cow_inflight.is_none()
                && self.meta_ops.is_empty()
                && !self.has_dirty_wal_shards()
                && self.retired_pending.is_empty()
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
        {
            let _ = self.quiesce()?;
        }
        let sids = self.shard_ids.clone();
        for sid in sids {
            if self
                .shards
                .get(sid as usize)
                .and_then(|s| s.as_ref())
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
    pub(super) fn has_pending_wal_ops(&self) -> bool {
        self.has_dirty_wal_shards()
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

    /// Poll completed async reads from this store's `BlockDevice` into `out`,
    /// reusing the store's internal completion scratch buffer.
    pub fn poll_read_completions_into(&mut self, out: &mut Vec<(u64, io::Result<bytes::Bytes>)>) {
        if !self.staging_reads.is_empty() {
            for (token, data) in self.staging_reads.drain(..) {
                out.push((token, Ok(data)));
            }
        }
        self.dev.poll_completions_into(&mut self.dev_scratch);
        let mut i = 0;
        while i < self.dev_scratch.len() {
            match self.dev_scratch[i] {
                crate::device::DevCompletion::Read { .. }
                | crate::device::DevCompletion::ReadFixed { .. } => {
                    let c = self.dev_scratch.swap_remove(i);
                    match c {
                        crate::device::DevCompletion::Read { token, result } => {
                            let res = result.map(|mut buf| {
                                buf.detach_pool();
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
                        _ => unreachable!(),
                    }
                }
                crate::device::DevCompletion::Write { .. }
                | crate::device::DevCompletion::Sync { .. } => {
                    // Preserve non-read CQEs for the next poll_op_completions_into call.
                    i += 1;
                }
            }
        }
    }
}
