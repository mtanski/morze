//! Async submission paths and per-key FIFO metadata pipeline (`KeyPipeline`)
//! for `LaneExtentStore`.

use std::io;
use std::sync::Arc;

use crate::device::{AlignedBuf, FlushPolicy, ALIGN};
use crate::extent_alloc::ExtentList;
use crate::unit_manager::UnitId;

use super::{
    clone_io_error, AwaitingSyncOp, ChunkExtentMeta, ChunkId, ExtentCompletion, ExtentSubmit,
    KeyOpKind, KeyOpState, KeyPipeline, KeyPipelineEntry, LaneExtentStore, PendingMetaUpdate,
    PendingRmwAppend, PendingWrite, StagingBatch, StagingOp, TailBlock, PACKED_THRESHOLD_BYTES,
    SYNTHETIC_TOKEN_BIT,
};

impl LaneExtentStore {
    pub(super) fn alloc_synth_token(&mut self) -> u64 {
        let tok = SYNTHETIC_TOKEN_BIT | self.next_synth_token;
        self.next_synth_token = self.next_synth_token.wrapping_add(1);
        tok
    }

    /// Allocate a single unit from `unit_cache`, draining grants at most once.
    /// Returns `WouldBlock` if a refill is already in flight, or `StorageFull`
    /// (`ENOSPC`) if truly exhausted.
    pub(super) fn alloc_unit_no_spin(&mut self) -> io::Result<UnitId> {
        if let Some(u) = self.unit_cache.try_alloc() {
            return Ok(u);
        }
        self.unit_cache.drain_grants();
        if let Some(u) = self.unit_cache.try_alloc() {
            return Ok(u);
        }
        if self.unit_cache.in_flight_refill() > 0 {
            Err(io::Error::from(io::ErrorKind::WouldBlock))
        } else {
            Err(io::Error::from_raw_os_error(libc::ENOSPC))
        }
    }

    pub(super) fn key_has_inflight(&self, key: &(u16, u32, ChunkId)) -> bool {
        self.key_pipelines
            .get(key)
            .is_some_and(KeyPipeline::has_inflight)
    }

    pub(super) fn key_has_rmw_pending(&self, key: &(u16, u32, ChunkId)) -> bool {
        self.rmw_reads.values().any(|r| &r.key == key)
    }

    pub(super) fn pipeline_push(
        &mut self,
        key: (u16, u32, ChunkId),
        base_meta: Option<ChunkExtentMeta>,
        entry: KeyPipelineEntry,
    ) {
        self.key_pipelines
            .entry(key)
            .or_insert_with(|| KeyPipeline::new(base_meta))
            .entries
            .push_back(entry);
    }

    pub(super) fn pipeline_mark_result(
        &mut self,
        key: (u16, u32, ChunkId),
        op_token: u64,
        result: Result<(), io::Error>,
        owned_blocks: ExtentList,
        owned_units: Vec<UnitId>,
        out: &mut Vec<ExtentCompletion>,
    ) {
        if let Some(pipe) = self.key_pipelines.get_mut(&key) {
            if let Some(entry) = pipe.entries.iter_mut().find(|e| e.op_token == op_token) {
                entry.state = match result {
                    Ok(()) => KeyOpState::Succeeded,
                    Err(e) => KeyOpState::Failed(e),
                };
                if !owned_blocks.is_empty() {
                    entry.owned_blocks = owned_blocks;
                }
                if !owned_units.is_empty() {
                    entry.owned_units = owned_units;
                }
            }
        }
        self.pipeline_drain_ready(key, out);
    }

    fn free_entry_owned(&mut self, owned_blocks: ExtentList, owned_units: Vec<UnitId>) {
        if !owned_blocks.is_empty() {
            self.zone_alloc
                .free_extents(&owned_blocks, &mut self.unit_cache);
        }
        if !owned_units.is_empty() {
            let _ = self.unit_cache.release(owned_units);
        }
    }

    /// Drain all ready entries from the front of `key`'s FIFO metadata pipeline.
    pub(super) fn pipeline_drain_ready(
        &mut self,
        key: (u16, u32, ChunkId),
        out: &mut Vec<ExtentCompletion>,
    ) {
        let defer_writes = matches!(
            self.flush_policy,
            FlushPolicy::Fsync | FlushPolicy::Durable { .. }
        );
        loop {
            let is_ready = self
                .key_pipelines
                .get(&key)
                .and_then(|p| p.entries.front())
                .is_some_and(|e| !matches!(e.state, KeyOpState::InFlight));
            if !is_ready {
                break;
            }
            let entry = self
                .key_pipelines
                .get_mut(&key)
                .unwrap()
                .entries
                .pop_front()
                .unwrap();

            match entry.state {
                KeyOpState::InFlight => unreachable!(),
                KeyOpState::Succeeded => {
                    let apply_err = if let Some(mu) = entry.meta_update {
                        let applied_meta = if mu.is_delete {
                            None
                        } else {
                            Some(mu.meta.clone())
                        };
                        match self.apply_pending_meta_update(mu) {
                            Ok(()) => {
                                if let Some(pipe) = self.key_pipelines.get_mut(&key) {
                                    pipe.base_meta = applied_meta;
                                }
                                None
                            }
                            Err(e) => Some(e),
                        }
                    } else {
                        None
                    };
                    if let Some(e) = apply_err {
                        self.free_entry_owned(entry.owned_blocks, entry.owned_units);
                        if entry.kind == KeyOpKind::Append {
                            self.fail_dependent_stream_ops(key, &e, out);
                        }
                        out.push(ExtentCompletion::Write {
                            token: entry.op_token,
                            result: Err(e),
                        });
                    } else if entry.is_durable_wait && defer_writes {
                        let tok = entry.sync_token.unwrap_or(entry.op_token);
                        self.awaiting_sync.push(AwaitingSyncOp {
                            token: tok,
                            new_len: entry.new_len,
                        });
                    } else {
                        out.push(ExtentCompletion::Write {
                            token: entry.op_token,
                            result: Ok(entry.new_len),
                        });
                    }
                }
                KeyOpState::Failed(err) => {
                    let is_superseded = self
                        .key_pipelines
                        .get(&key)
                        .and_then(|p| p.entries.front())
                        .is_some_and(|next| matches!(next.kind, KeyOpKind::Put | KeyOpKind::Delete));

                    if entry.kind == KeyOpKind::Put && is_superseded {
                        // A later Put or Delete supersedes this failed Put; free
                        // its newly allocated extents and let the next op proceed.
                        self.free_entry_owned(entry.owned_blocks, entry.owned_units);
                        out.push(ExtentCompletion::Write {
                            token: entry.op_token,
                            result: Err(err),
                        });
                    } else if entry.kind == KeyOpKind::Append {
                        self.free_entry_owned(entry.owned_blocks, entry.owned_units);
                        // Fail any subsequent dependent Append or Seal behind this failed Append.
                        self.fail_dependent_stream_ops(key, &err, out);
                        let rollback = self
                            .key_pipelines
                            .get(&key)
                            .and_then(|p| p.base_meta.clone());
                        let next_is_superseding = self
                            .key_pipelines
                            .get(&key)
                            .and_then(|p| p.entries.front())
                            .is_some_and(|n| matches!(n.kind, KeyOpKind::Put | KeyOpKind::Delete));
                        if !next_is_superseding {
                            match rollback {
                                Some(m) => self.index_insert(key, m),
                                None => {
                                    self.index_remove(&key);
                                }
                            }
                            self.tail_cache_remove(&key);
                        }
                        out.push(ExtentCompletion::Write {
                            token: entry.op_token,
                            result: Err(err),
                        });
                    } else {
                        self.free_entry_owned(entry.owned_blocks, entry.owned_units);
                        if !is_superseded {
                            if let Some(mu) = entry.meta_update {
                                if !mu.is_delete {
                                    self.rollback_index_update(mu);
                                }
                            }
                            let rollback = self
                                .key_pipelines
                                .get(&key)
                                .and_then(|p| p.base_meta.clone());
                            match rollback {
                                Some(m) => self.index_insert(key, m),
                                None => {
                                    self.index_remove(&key);
                                }
                            }
                            self.tail_cache_remove(&key);
                        }
                        out.push(ExtentCompletion::Write {
                            token: entry.op_token,
                            result: Err(err),
                        });
                    }
                }
            }
        }
        if self
            .key_pipelines
            .get(&key)
            .is_some_and(|p| p.entries.is_empty())
        {
            self.key_pipelines.remove(&key);
        }
    }

    fn fail_dependent_stream_ops(
        &mut self,
        key: (u16, u32, ChunkId),
        cause: &io::Error,
        out: &mut Vec<ExtentCompletion>,
    ) {
        let mut drained = Vec::new();
        if let Some(pipe) = self.key_pipelines.get_mut(&key) {
            while let Some(front) = pipe.entries.front() {
                if matches!(front.kind, KeyOpKind::Append | KeyOpKind::Seal) {
                    drained.push(pipe.entries.pop_front().unwrap());
                } else {
                    break;
                }
            }
        }
        for dep in drained {
            self.free_entry_owned(dep.owned_blocks, dep.owned_units);
            if matches!(dep.state, KeyOpState::InFlight) {
                if let Some(pw) = self.inflight_writes.get_mut(&dep.op_token) {
                    if pw.first_err.is_none() {
                        pw.first_err = Some(clone_io_error(cause));
                    }
                }
            } else {
                out.push(ExtentCompletion::Write {
                    token: dep.op_token,
                    result: Err(clone_io_error(cause)),
                });
            }
        }
    }

    /// Async create of an empty chunk in pool 0. Never calls `flush_shard_wal_sync`.
    pub fn submit_create(&mut self, shard: u16, chunk_id: ChunkId) -> io::Result<ExtentSubmit> {
        self.submit_create_in_pool(shard, 0, chunk_id)
    }

    /// Async create of an empty chunk in `(shard, pool_id)`.
    /// Never calls `flush_shard_wal_sync`.
    pub fn submit_create_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
    ) -> io::Result<ExtentSubmit> {
        self.shard(shard)?.check_headroom()?;
        let key = (shard, pool_id, chunk_id);
        if self.index.contains_key(&key) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "chunk already exists",
            ));
        }
        let meta = ChunkExtentMeta::default();
        self.index_insert(key, meta.clone());
        self.tail_cache_remove(&key);
        let is_durable = matches!(
            self.flush_policy,
            FlushPolicy::Fsync | FlushPolicy::Durable { .. }
        );
        if self.key_has_inflight(&key) {
            let tok = self.alloc_synth_token();
            let mu = PendingMetaUpdate {
                shard,
                pool_id,
                chunk_id,
                meta,
                prev_meta: None,
                old_legacy: Vec::new(),
                old_blocks: ExtentList::empty(),
                is_delete: false,
            };
            self.pipeline_push(
                key,
                None,
                KeyPipelineEntry {
                    op_token: tok,
                    kind: KeyOpKind::Create,
                    state: KeyOpState::Succeeded,
                    meta_update: Some(mu),
                    new_len: 0,
                    sync_token: if is_durable { Some(tok) } else { None },
                    is_durable_wait: is_durable,
                    owned_blocks: ExtentList::empty(),
                    owned_units: Vec::new(),
                },
            );
            return Ok(ExtentSubmit::Pending(tok));
        }

        if let Err(e) = self.mdb_put_in_pool(shard, pool_id, chunk_id, &meta) {
            self.index_remove(&key);
            return Err(e);
        }
        if matches!(
            self.flush_policy,
            FlushPolicy::Delayed { .. } | FlushPolicy::Durable { .. } | FlushPolicy::Fsync
        ) {
            self.dirty = true;
        }
        Ok(if is_durable {
            let tok = self.alloc_synth_token();
            self.awaiting_sync.push(AwaitingSyncOp {
                token: tok,
                new_len: 0,
            });
            ExtentSubmit::Pending(tok)
        } else {
            ExtentSubmit::Done(Ok(0))
        })
    }

    /// Submit one or more aligned write segments to `BlockDevice` and record
    /// the op in `inflight_writes` / `dev_to_op`.
    pub(super) fn submit_write_segments(
        &mut self,
        key: (u16, u32, ChunkId),
        segments: &[(u64, Arc<AlignedBuf>, usize)],
        new_len: u64,
        owned_blocks: ExtentList,
        owned_units: Vec<UnitId>,
        meta_update: Option<PendingMetaUpdate>,
    ) -> io::Result<u64> {
        let mut op_token: Option<u64> = None;
        let mut aligned_bytes = 0u64;
        let mut submitted_count = 0usize;

        for (dev_off, buf, aligned_len) in segments {
            match self.dev.submit_write(*dev_off, Arc::clone(buf), *aligned_len) {
                Ok(dev_tok) => {
                    let ot = *op_token.get_or_insert(dev_tok);
                    self.dev_to_op.insert(dev_tok, ot);
                    submitted_count += 1;
                    aligned_bytes += *aligned_len as u64;
                }
                Err(e) => {
                    if let Some(ot) = op_token {
                        self.inflight_writes.insert(
                            ot,
                            PendingWrite {
                                key,
                                new_len,
                                aligned_bytes,
                                remaining_sqes: submitted_count,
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
                key,
                new_len,
                aligned_bytes,
                remaining_sqes: submitted_count,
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

    /// Close and submit the open coalesced staging buffer as a single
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
                let key = first
                    .meta_update
                    .as_ref()
                    .map(|mu| (mu.shard, mu.pool_id, mu.chunk_id))
                    .unwrap_or((0, 0, 0));
                self.dev_to_op.insert(dev_tok, first.token);
                self.inflight_writes.insert(
                    first.token,
                    PendingWrite {
                        key,
                        new_len: first.new_len,
                        aligned_bytes: len as u64,
                        remaining_sqes: 1,
                        first_err: None,
                        owned_blocks: ExtentList::empty(),
                        owned_units: Vec::new(),
                        meta_update: first.meta_update,
                        is_staging: true,
                        extra_ops,
                    },
                );
                Ok(())
            }
            Err(e) => {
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

    fn submit_empty_put(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        version: (u64, u32),
        encoding_id: u8,
        prev_meta: Option<ChunkExtentMeta>,
    ) -> io::Result<ExtentSubmit> {
        let key = (shard, pool_id, chunk_id);
        let meta = ChunkExtentMeta {
            len: 0,
            sealed: true,
            crc: 0,
            extents: Vec::new(),
            block_extents: ExtentList::empty(),
            version,
            encoding_id,
        };
        let old_legacy = prev_meta
            .as_ref()
            .map(|m| m.extents.clone())
            .unwrap_or_default();
        let old_blocks = prev_meta
            .as_ref()
            .map(|m| m.block_extents.clone())
            .unwrap_or_default();
        let is_durable = matches!(
            self.flush_policy,
            FlushPolicy::Fsync | FlushPolicy::Durable { .. }
        );
        if self.key_has_inflight(&key) {
            self.index_insert(key, meta.clone());
            let tok = self.alloc_synth_token();
            let base = prev_meta.clone();
            self.pipeline_push(
                key,
                base,
                KeyPipelineEntry {
                    op_token: tok,
                    kind: KeyOpKind::Put,
                    state: KeyOpState::Succeeded,
                    meta_update: Some(PendingMetaUpdate {
                        shard,
                        pool_id,
                        chunk_id,
                        meta,
                        prev_meta,
                        old_legacy,
                        old_blocks,
                        is_delete: false,
                    }),
                    new_len: 0,
                    sync_token: if is_durable { Some(tok) } else { None },
                    is_durable_wait: is_durable,
                    owned_blocks: ExtentList::empty(),
                    owned_units: Vec::new(),
                },
            );
            return Ok(ExtentSubmit::Pending(tok));
        }
        self.mdb_put_in_pool(shard, pool_id, chunk_id, &meta)?;
        self.index_insert(key, meta);
        self.retired_pending.push_legacy(old_legacy);
        self.retired_pending.push_blocks(old_blocks);
        if matches!(
            self.flush_policy,
            FlushPolicy::Delayed { .. } | FlushPolicy::Durable { .. } | FlushPolicy::Fsync
        ) {
            self.dirty = true;
        }
        Ok(if is_durable {
            let tok = self.alloc_synth_token();
            self.awaiting_sync.push(AwaitingSyncOp {
                token: tok,
                new_len: 0,
            });
            ExtentSubmit::Pending(tok)
        } else {
            ExtentSubmit::Done(Ok(0))
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn stage_packed_put(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        version: (u64, u32),
        encoding_id: u8,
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

        let need_flush = match &self.staging {
            Some(st) => {
                st.dev_off + st.len as u64 != dev_off
                    || st.len + aligned_len > self.staging_buf_bytes
            }
            None => false,
        };
        if need_flush {
            if let Err(e) = self.flush_staging() {
                let mut roll = ExtentList::empty();
                roll.push(ext);
                self.zone_alloc.free_extents(&roll, &mut self.unit_cache);
                return Err(e);
            }
            if self.staging.is_some() {
                let mut roll = ExtentList::empty();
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
        let mut block_extents = ExtentList::empty();
        block_extents.push(ext);
        let meta = ChunkExtentMeta {
            len: data_len as u64,
            sealed: true,
            crc,
            extents: Vec::new(),
            block_extents,
            version,
            encoding_id,
        };
        let old_legacy = prev_meta
            .as_ref()
            .map(|m| m.extents.clone())
            .unwrap_or_default();
        let old_blocks = prev_meta
            .as_ref()
            .map(|m| m.block_extents.clone())
            .unwrap_or_default();
        let is_durable = matches!(
            self.flush_policy,
            FlushPolicy::Fsync | FlushPolicy::Durable { .. }
        );
        st.len += aligned_len;
        st.ops.push(StagingOp {
            token: op_token,
            new_len: data_len as u64,
            meta_update: Some(PendingMetaUpdate {
                shard,
                pool_id,
                chunk_id,
                meta: meta.clone(),
                prev_meta: prev_meta.clone(),
                old_legacy,
                old_blocks,
                is_delete: false,
            }),
        });

        self.pipeline_push(
            key,
            prev_meta,
            KeyPipelineEntry {
                op_token,
                kind: KeyOpKind::Put,
                state: KeyOpState::InFlight,
                meta_update: None,
                new_len: data_len as u64,
                sync_token: if is_durable { Some(op_token) } else { None },
                is_durable_wait: is_durable,
                owned_blocks: ExtentList::empty(),
                owned_units: Vec::new(),
            },
        );
        self.index_insert(key, meta);
        self.dirty = true;
        Ok(ExtentSubmit::Pending(op_token))
    }

    /// Async gather whole-chunk put in `(shard, pool_id)` with version `(0, 0)` and `encoding_id = 0`.
    pub fn submit_put_gather_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        segments: &[bytes::Bytes],
    ) -> io::Result<ExtentSubmit> {
        self.submit_put_gather_versioned_in_pool(shard, pool_id, chunk_id, (0, 0), 0, segments)
    }

    /// Async gather whole-chunk put in `(shard, pool_id)` with out-of-band version and encoding metadata.
    pub fn submit_put_gather_versioned_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        version: (u64, u32),
        encoding_id: u8,
        segments: &[bytes::Bytes],
    ) -> io::Result<ExtentSubmit> {
        self.shard(shard)?.check_headroom()?;
        let data_len: usize = segments.iter().map(|s| s.len()).sum();
        let key = (shard, pool_id, chunk_id);
        let prev_meta = self.index.get(&key).cloned();
        self.tail_cache_remove(&key);

        if data_len == 0 {
            return self.submit_empty_put(shard, pool_id, chunk_id, version, encoding_id, prev_meta);
        }

        let align_sz = ALIGN as usize;
        let aligned_len = data_len.div_ceil(align_sz) * align_sz;
        let want_blocks = (aligned_len / align_sz) as u32;
        let zone_blocks = self.zone_alloc.zone_blocks();

        if aligned_len <= PACKED_THRESHOLD_BYTES && want_blocks <= zone_blocks {
            return self.stage_packed_put(
                shard,
                pool_id,
                chunk_id,
                version,
                encoding_id,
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

        let min_ext = (256 * 1024 / align_sz).max(1) as u32;
        let block_extents =
            self.zone_alloc
                .allocate(shard, want_blocks, min_ext, &mut self.unit_cache)?;
        let mut hasher = crc32fast::Hasher::new();
        let mut write_segs: smallvec::SmallVec<[(u64, Arc<AlignedBuf>, usize); 4]> =
            smallvec::SmallVec::with_capacity(block_extents.len());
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
            write_segs.push((
                self.data_offset + ext.byte_offset(),
                Arc::new(abuf),
                ext_aligned_len,
            ));
        }
        assert_eq!(bytes_written, data_len);
        let crc = hasher.finalize();

        let meta = ChunkExtentMeta {
            len: data_len as u64,
            sealed: true,
            crc,
            extents: Vec::new(),
            block_extents: block_extents.clone(),
            version,
            encoding_id,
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
            prev_meta: prev_meta.clone(),
            old_legacy,
            old_blocks,
            is_delete: false,
        };
        let op_token = self.submit_write_segments(
            key,
            &write_segs,
            data_len as u64,
            block_extents,
            Vec::new(),
            Some(meta_update),
        )?;
        let is_durable = matches!(
            self.flush_policy,
            FlushPolicy::Fsync | FlushPolicy::Durable { .. }
        );
        self.pipeline_push(
            key,
            prev_meta,
            KeyPipelineEntry {
                op_token,
                kind: KeyOpKind::Put,
                state: KeyOpState::InFlight,
                meta_update: None,
                new_len: data_len as u64,
                sync_token: if is_durable { Some(op_token) } else { None },
                is_durable_wait: is_durable,
                owned_blocks: ExtentList::empty(),
                owned_units: Vec::new(),
            },
        );
        self.index_insert(key, meta);
        self.dirty = true;
        Ok(ExtentSubmit::Pending(op_token))
    }

    /// Async whole-chunk put in `(shard, pool_id)` with version `(0, 0)` and `encoding_id = 0`.
    pub fn submit_put_whole_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        data: &[u8],
    ) -> io::Result<ExtentSubmit> {
        self.submit_put_whole_versioned_in_pool(shard, pool_id, chunk_id, (0, 0), 0, data)
    }

    /// Async whole-chunk put in `(shard, pool_id)` with out-of-band version and encoding metadata.
    pub fn submit_put_whole_versioned_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        version: (u64, u32),
        encoding_id: u8,
        data: &[u8],
    ) -> io::Result<ExtentSubmit> {
        self.shard(shard)?.check_headroom()?;
        let data_len = data.len();
        let key = (shard, pool_id, chunk_id);
        let prev_meta = self.index.get(&key).cloned();
        self.tail_cache_remove(&key);

        if data_len == 0 {
            return self.submit_empty_put(shard, pool_id, chunk_id, version, encoding_id, prev_meta);
        }

        let align_sz = ALIGN as usize;
        let aligned_len = data_len.div_ceil(align_sz) * align_sz;
        let zone_blocks = self.zone_alloc.zone_blocks();
        let want_blocks = (aligned_len / align_sz) as u32;

        if aligned_len <= PACKED_THRESHOLD_BYTES && want_blocks <= zone_blocks {
            return self.stage_packed_put(
                shard,
                pool_id,
                chunk_id,
                version,
                encoding_id,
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
        let (segments, new_units, rmw_opt) =
            self.prepare_append_segments(shard, pool_id, chunk_id, 0, data, &mut meta, false)?;
        assert!(rmw_opt.is_none());
        meta.sealed = true;
        meta.version = version;
        meta.encoding_id = encoding_id;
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
            prev_meta: prev_meta.clone(),
            old_legacy,
            old_blocks,
            is_delete: false,
        };
        let op_token = self.submit_write_segments(
            key,
            &segments,
            new_len,
            ExtentList::empty(),
            new_units,
            Some(meta_update),
        )?;
        let is_durable = matches!(
            self.flush_policy,
            FlushPolicy::Fsync | FlushPolicy::Durable { .. }
        );
        self.pipeline_push(
            key,
            prev_meta,
            KeyPipelineEntry {
                op_token,
                kind: KeyOpKind::Put,
                state: KeyOpState::InFlight,
                meta_update: None,
                new_len,
                sync_token: if is_durable { Some(op_token) } else { None },
                is_durable_wait: is_durable,
                owned_blocks: ExtentList::empty(),
                owned_units: Vec::new(),
            },
        );
        self.index_insert(key, meta);
        self.dirty = true;
        Ok(ExtentSubmit::Pending(op_token))
    }

    /// Build aligned `(dev_off, Arc<AlignedBuf>, aligned_len)` write segments
    /// for appending `data` at `offset` into `meta`. When `allow_async_rmw` is
    /// true and `head > 0` misses `tail_cache`, returns an async RMW head-read
    /// descriptor instead of issuing a synchronous read.
    #[allow(clippy::type_complexity, clippy::too_many_arguments)]
    fn prepare_append_segments(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        offset: u64,
        data: &[u8],
        meta: &mut ChunkExtentMeta,
        allow_async_rmw: bool,
    ) -> io::Result<(
        Vec<(u64, Arc<AlignedBuf>, usize)>,
        Vec<UnitId>,
        Option<(u64, usize, usize, AlignedBuf, usize)>,
    )> {
        let unit_sz = self.alloc_unit_bytes;
        let align_sz = ALIGN as usize;
        let mut cursor = 0usize;
        let mut cur_off = offset;
        let mut new_units: Vec<UnitId> = Vec::new();
        let mut segments: Vec<(u64, Arc<AlignedBuf>, usize)> = Vec::new();
        let mut rmw_first: Option<(u64, usize, usize, AlignedBuf, usize)> = None;
        let key = (shard, pool_id, chunk_id);

        while cursor < data.len() {
            let ext_idx = (cur_off / unit_sz) as usize;
            let in_unit = cur_off % unit_sz;
            if ext_idx >= meta.extents.len() {
                let unit = match self.alloc_unit_no_spin() {
                    Ok(u) => u,
                    Err(e) => {
                        if !new_units.is_empty() {
                            let _ = self.unit_cache.release(new_units);
                        }
                        return Err(e);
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

            let mut need_async_rmw = false;
            if head > 0 {
                let cached = self
                    .tail_cache_get(&key)
                    .filter(|tb| tb.aligned_dev_off == aligned_start);
                if let Some(tb) = cached {
                    let copy_len = head.min(tb.valid_len);
                    abuf.as_mut_slice()[..copy_len].copy_from_slice(&tb.data[..copy_len]);
                } else if allow_async_rmw {
                    need_async_rmw = true;
                } else {
                    if !new_units.is_empty() {
                        let _ = self.unit_cache.release(new_units);
                    }
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "unexpected uncached head on whole-chunk put",
                    ));
                }
            }

            abuf.as_mut_slice()[head..total_end].copy_from_slice(slice);

            let tail_rem = total_end % align_sz;
            if !need_async_rmw {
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
            }

            let mut hasher = crc32fast::Hasher::new_with_initial(meta.crc);
            hasher.update(slice);
            meta.crc = hasher.finalize();

            cur_off += chunk_len as u64;
            meta.len = cur_off;
            cursor += chunk_len;
            if need_async_rmw {
                rmw_first = Some((aligned_start, head, tail_rem, abuf, aligned_len));
            } else {
                segments.push((aligned_start, Arc::new(abuf), aligned_len));
            }
        }

        Ok((segments, new_units, rmw_first))
    }

    /// Atomically create a new unsealed chunk at offset 0 and append `data` to
    /// it in `(shard, pool_id)`. On `WouldBlock` or any error before the write
    /// SQE is accepted, no 0-byte chunk is inserted into `index` or `mdb` and
    /// no synthetic token is leaked.
    pub fn submit_create_and_append_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
        data: &[u8],
    ) -> io::Result<ExtentSubmit> {
        if data.is_empty() {
            return self.submit_create_in_pool(shard, pool_id, chunk_id);
        }
        self.shard(shard)?.check_headroom()?;
        let key = (shard, pool_id, chunk_id);
        if self.key_has_rmw_pending(&key) {
            return Err(io::Error::from(io::ErrorKind::WouldBlock));
        }
        if self.index.contains_key(&key) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "chunk already exists",
            ));
        }
        let mut meta = ChunkExtentMeta::default();
        let (segments, new_units, rmw_first) =
            match self.prepare_append_segments(shard, pool_id, chunk_id, 0, data, &mut meta, true) {
                Ok(res) => res,
                Err(e) => {
                    self.tail_cache_remove(&key);
                    return Err(e);
                }
            };
        debug_assert!(rmw_first.is_none(), "offset 0 append cannot require RMW");
        let _ = rmw_first;
        let new_len = meta.len;
        let meta_update = PendingMetaUpdate {
            shard,
            pool_id,
            chunk_id,
            meta: meta.clone(),
            prev_meta: None,
            old_legacy: Vec::new(),
            old_blocks: ExtentList::empty(),
            is_delete: false,
        };
        let is_durable = matches!(
            self.flush_policy,
            FlushPolicy::Fsync | FlushPolicy::Durable { .. }
        );
        let op_token = match self.submit_write_segments(
            key,
            &segments,
            new_len,
            ExtentList::empty(),
            new_units,
            Some(meta_update),
        ) {
            Ok(tok) => tok,
            Err(e) => {
                self.tail_cache_remove(&key);
                return Err(e);
            }
        };
        self.pipeline_push(
            key,
            None,
            KeyPipelineEntry {
                op_token,
                kind: KeyOpKind::Append,
                state: KeyOpState::InFlight,
                meta_update: None,
                new_len,
                sync_token: if is_durable { Some(op_token) } else { None },
                is_durable_wait: is_durable,
                owned_blocks: ExtentList::empty(),
                owned_units: Vec::new(),
            },
        );
        self.index_insert(key, meta);
        self.dirty = true;
        Ok(ExtentSubmit::Pending(op_token))
    }

    /// Async offset-checked sequential append in `(shard, pool_id)`.
    /// Uses `tail_cache` when warm, or submits an async 4 KiB head-block RMW
    /// read when `head > 0` misses `tail_cache` (never performs sync reads).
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
        if self.key_has_rmw_pending(&key) {
            return Err(io::Error::from(io::ErrorKind::WouldBlock));
        }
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

        let (segments, new_units, rmw_first) =
            self.prepare_append_segments(shard, pool_id, chunk_id, offset, data, &mut meta, true)?;
        let new_len = meta.len;
        let meta_update = PendingMetaUpdate {
            shard,
            pool_id,
            chunk_id,
            meta: meta.clone(),
            prev_meta: Some(prev_meta.clone()),
            old_legacy: Vec::new(),
            old_blocks: ExtentList::empty(),
            is_delete: false,
        };
        let is_durable = matches!(
            self.flush_policy,
            FlushPolicy::Fsync | FlushPolicy::Durable { .. }
        );

        if let Some((aligned_start, head, tail_rem, first_buf, first_aligned_len)) = rmw_first {
            let read_tok = match self
                .dev
                .submit_read_auto(aligned_start, ALIGN as usize, None)
            {
                Ok(t) => t,
                Err((e, _)) => {
                    if !new_units.is_empty() {
                        let _ = self.unit_cache.release(new_units);
                    }
                    return Err(e);
                }
            };
            let op_token = self.alloc_synth_token();
            self.rmw_reads.insert(
                read_tok,
                PendingRmwAppend {
                    op_token,
                    key,
                    aligned_start,
                    head,
                    tail_rem,
                    first_buf,
                    first_aligned_len,
                    segments,
                    new_len,
                    owned_units: new_units,
                    meta_update,
                },
            );
            self.pipeline_push(
                key,
                Some(prev_meta),
                KeyPipelineEntry {
                    op_token,
                    kind: KeyOpKind::Append,
                    state: KeyOpState::InFlight,
                    meta_update: None,
                    new_len,
                    sync_token: if is_durable { Some(op_token) } else { None },
                    is_durable_wait: is_durable,
                    owned_blocks: ExtentList::empty(),
                    owned_units: Vec::new(),
                },
            );
            self.index_insert(key, meta);
            self.dirty = true;
            return Ok(ExtentSubmit::Pending(op_token));
        }

        let op_token = self.submit_write_segments(
            key,
            &segments,
            new_len,
            ExtentList::empty(),
            new_units,
            Some(meta_update),
        )?;
        self.pipeline_push(
            key,
            Some(prev_meta),
            KeyPipelineEntry {
                op_token,
                kind: KeyOpKind::Append,
                state: KeyOpState::InFlight,
                meta_update: None,
                new_len,
                sync_token: if is_durable { Some(op_token) } else { None },
                is_durable_wait: is_durable,
                owned_blocks: ExtentList::empty(),
                owned_units: Vec::new(),
            },
        );
        self.index_insert(key, meta);
        self.dirty = true;
        Ok(ExtentSubmit::Pending(op_token))
    }

    /// Async seal in `(shard, pool_id)`. Evicts `tail_cache`, marks `sealed`,
    /// and queues metadata behind any `InFlight` op on the same key.
    pub fn submit_seal_in_pool(
        &mut self,
        shard: u16,
        pool_id: u32,
        chunk_id: ChunkId,
    ) -> io::Result<ExtentSubmit> {
        let key = (shard, pool_id, chunk_id);
        let prev_meta = self
            .index
            .get(&key)
            .cloned()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "chunk not found"))?;
        let mut meta = prev_meta.clone();
        let new_len = meta.len;
        meta.sealed = true;
        self.tail_cache_remove(&key);
        let is_durable = matches!(
            self.flush_policy,
            FlushPolicy::Fsync | FlushPolicy::Durable { .. }
        );

        if self.key_has_inflight(&key) {
            self.index_insert(key, meta.clone());
            self.dirty = true;
            let tok = self.alloc_synth_token();
            self.pipeline_push(
                key,
                Some(prev_meta.clone()),
                KeyPipelineEntry {
                    op_token: tok,
                    kind: KeyOpKind::Seal,
                    state: KeyOpState::Succeeded,
                    meta_update: Some(PendingMetaUpdate {
                        shard,
                        pool_id,
                        chunk_id,
                        meta,
                        prev_meta: Some(prev_meta),
                        old_legacy: Vec::new(),
                        old_blocks: ExtentList::empty(),
                        is_delete: false,
                    }),
                    new_len,
                    sync_token: if is_durable { Some(tok) } else { None },
                    is_durable_wait: is_durable,
                    owned_blocks: ExtentList::empty(),
                    owned_units: Vec::new(),
                },
            );
            return Ok(ExtentSubmit::Pending(tok));
        }

        self.mdb_put_in_pool(shard, pool_id, chunk_id, &meta)?;
        self.index_insert(key, meta);
        self.dirty = true;

        Ok(if is_durable {
            let tok = self.alloc_synth_token();
            self.awaiting_sync.push(AwaitingSyncOp {
                token: tok,
                new_len,
            });
            ExtentSubmit::Pending(tok)
        } else {
            ExtentSubmit::Done(Ok(new_len))
        })
    }
}
