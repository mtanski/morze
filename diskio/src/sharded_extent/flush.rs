//! Async flush driver, completion polling, RMW head-read continuation, and
//! reactor park doorbell helpers for `LaneExtentStore`.

use std::io;
use std::sync::Arc;

use crate::device::{AlignedOwner, DevCompletion, FixedBufOwner, FlushPolicy, ALIGN};
use crate::extent_alloc::ExtentList;
use crate::unit_manager::UnitId;

use super::{
    clone_io_error, AwaitingSyncOp, ExtentCompletion, LaneExtentStore, MetaIoKind,
    PendingRmwAppend, TailBlock, WalBatchInflight, DURABLE_BATCH_CAP, SYNC_BYTES,
};

impl LaneExtentStore {
    /// Arm the unit-refill wakeup doorbell before parking the lane reactor.
    /// Returns `Ok(false)` if grants are already pending and the caller should
    /// not sleep.
    pub fn prepare_park(&mut self) -> io::Result<bool> {
        if !self.unit_cache.prepare_sleep() {
            return Ok(false);
        }
        if self.dev.attached() && !self.doorbell_armed {
            let tok = self.dev.submit_poll_readable(self.unit_cache.doorbell_fd())?;
            self.doorbell_armed = true;
            self.meta_ops.insert(tok, MetaIoKind::UnitDoorbell);
            self.dev.submit_pending_now();
        }
        Ok(true)
    }

    /// Clear the sleep flag and drain newly arrived unit grants upon wakeup.
    pub fn finish_park(&mut self) {
        self.unit_cache.clear_sleep();
        self.unit_cache.drain_grants();
    }

    /// Group-commit flush driver for async operations.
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
                    let (submitted, had_full, err) =
                        self.submit_pending_wal_writes(false, batch_id);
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
                    self.maybe_kick_cow_flush()?;
                }
                return Ok(());
            }
            FlushPolicy::Delayed { max_ms } => {
                if !self.has_dirty_wal_shards() && !self.retired_pending.is_empty() {
                    let retired = std::mem::take(&mut self.retired_pending);
                    self.retired_awaiting_sync.extend(retired);
                }
                let elapsed = self.last_sync.elapsed();
                let max_dur = std::time::Duration::from_millis(max_ms);
                let has_wal = self.has_dirty_wal_shards();
                let has_retired =
                    !self.retired_awaiting_sync.is_empty() || !self.retired_pending.is_empty();
                let should_sync = ((self.dirty || has_wal)
                    && (self.unsynced_bytes >= SYNC_BYTES || elapsed >= max_dur))
                    || (has_retired
                        && (elapsed >= max_dur || self.unit_cache.in_flight_refill() > 0));
                if should_sync {
                    match self.dev.submit_sync() {
                        Ok(sync_token) => {
                            let mut staged_wal = std::collections::VecDeque::new();
                            let had_full = self.prepare_wal_writes_into(&mut staged_wal);
                            let covered_retired = std::mem::take(&mut self.retired_awaiting_sync);
                            self.sync_inflight = true;
                            self.meta_ops.insert(
                                sync_token,
                                MetaIoKind::DelayedDataSync {
                                    covered_bytes: self.unsynced_bytes,
                                    covered_retired,
                                    staged_wal,
                                    had_full,
                                },
                            );
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                        Err(e) => return Err(e),
                    }
                } else if self.cow_inflight.is_none() {
                    self.maybe_kick_cow_flush()?;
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
                        || self.last_sync.elapsed()
                            >= std::time::Duration::from_millis(commit_ms));
                if !should_sync {
                    if self.cow_inflight.is_none() && self.awaiting_sync.is_empty() {
                        self.maybe_kick_cow_flush()?;
                    }
                    return Ok(());
                }
            }
            FlushPolicy::Fsync => {
                if self.cow_inflight.is_some() && self.has_dirty_wal_shards() {
                    return Ok(());
                }
                let has_work = !self.awaiting_sync.is_empty()
                    || self.has_dirty_wal_shards()
                    || self.dirty;
                if !has_work {
                    if self.cow_inflight.is_none() {
                        self.maybe_kick_cow_flush()?;
                    }
                    return Ok(());
                }
            }
        }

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

    fn maybe_kick_cow_flush(&mut self) -> io::Result<()> {
        let candidate = self.shard_ids.iter().copied().find(|&sid| {
            self.shards
                .get(sid as usize)
                .and_then(|s| s.as_ref())
                .is_some_and(|sh| sh.needs_cow_flush())
        });
        if let Some(sid) = candidate {
            let _ = self.maybe_start_cow_flush(sid)?;
        }
        Ok(())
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
                self.retired_pending.extend(wb.covered_retired);
                let mut deferred = wb.covered_ops;
                deferred.append(&mut self.awaiting_sync);
                self.awaiting_sync = deferred;
                self.dirty = true;
            } else {
                if !wb.used_dsync && matches!(self.flush_policy, FlushPolicy::Delayed { .. }) {
                    self.retired_awaiting_sync.extend(wb.covered_retired);
                } else {
                    self.release_retired(wb.covered_retired);
                }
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
                let _ = self.maybe_kick_cow_flush();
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

    fn complete_rmw_head_read(
        &mut self,
        mut rmw: PendingRmwAppend,
        result: io::Result<bytes::Bytes>,
        out: &mut Vec<ExtentCompletion>,
    ) {
        match result {
            Ok(head_bytes) => {
                let copy_len = rmw.head.min(head_bytes.len());
                rmw.first_buf.as_mut_slice()[..copy_len].copy_from_slice(&head_bytes[..copy_len]);
                let total_end = rmw.head + (rmw.first_aligned_len - rmw.head);
                let _ = total_end;
                if rmw.tail_rem == 0 {
                    self.tail_cache_remove(&rmw.key);
                } else {
                    let valid_tail = rmw.tail_rem;
                    let last_block_start = rmw.first_aligned_len - ALIGN as usize;
                    let mut data_blk = [0u8; ALIGN as usize];
                    data_blk[..valid_tail].copy_from_slice(
                        &rmw.first_buf.as_slice()[last_block_start..last_block_start + valid_tail],
                    );
                    self.tail_cache_insert(
                        rmw.key,
                        TailBlock {
                            aligned_dev_off: rmw.aligned_start + last_block_start as u64,
                            valid_len: valid_tail,
                            data: data_blk,
                            slot: 0,
                            referenced: false,
                        },
                    );
                }
                let mut all_segs = Vec::with_capacity(rmw.segments.len() + 1);
                all_segs.push((
                    rmw.aligned_start,
                    Arc::new(rmw.first_buf),
                    rmw.first_aligned_len,
                ));
                all_segs.extend(rmw.segments);
                match self.submit_write_segments(
                    rmw.key,
                    &all_segs,
                    rmw.new_len,
                    ExtentList::empty(),
                    rmw.owned_units,
                    Some(rmw.meta_update),
                ) {
                    Ok(dev_op_tok) => {
                        if let Some(pw) = self.inflight_writes.remove(&dev_op_tok) {
                            for v in self.dev_to_op.values_mut() {
                                if *v == dev_op_tok {
                                    *v = rmw.op_token;
                                }
                            }
                            self.inflight_writes.insert(rmw.op_token, pw);
                        }
                    }
                    Err(e) => {
                        self.pipeline_mark_result(
                            rmw.key,
                            rmw.op_token,
                            Err(e),
                            ExtentList::empty(),
                            Vec::new(),
                            out,
                        );
                    }
                }
            }
            Err(e) => {
                self.pipeline_mark_result(
                    rmw.key,
                    rmw.op_token,
                    Err(e),
                    ExtentList::empty(),
                    rmw.owned_units,
                    out,
                );
            }
        }
    }

    fn verify_crc_if_tracked(&self, token: u64, expected: Option<u32>, bytes: &bytes::Bytes) -> io::Result<()> {
        let _ = token;
        if let Some(exp) = expected {
            if crc32fast::hash(bytes) != exp {
                self.crc_mismatch_errors
                    .set(self.crc_mismatch_errors.get() + 1);
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "chunk crc32 mismatch",
                ));
            }
        }
        Ok(())
    }

    fn finish_read_cqe(
        &mut self,
        token: u64,
        result: io::Result<bytes::Bytes>,
        copyouts: &mut u64,
        is_fixed_low_watermark: Option<bool>,
    ) -> Option<(u64, io::Result<bytes::Bytes>)> {
        let _ = is_fixed_low_watermark;
        let _ = copyouts;
        if let Some(single) = self.single_unaligned_reads.remove(&token) {
            let res = result.and_then(|bytes| {
                let sliced = bytes.slice(single.head..single.head + single.len);
                self.verify_crc_if_tracked(single.op_token, single.expected_crc, &sliced)?;
                Ok(sliced)
            });
            return Some((single.op_token, res));
        }
        if let Some(op_token) = self.multi_dev_to_op.remove(&token) {
            let done = if let Some(mi) = self.multi_reads.get_mut(&op_token) {
                if let Some(span) = mi.spans.remove(&token) {
                    match result {
                        Ok(bytes) => {
                            let src = &bytes[span.head..span.head + span.len];
                            mi.out[span.dst_off..span.dst_off + span.len].copy_from_slice(src);
                        }
                        Err(e) => {
                            if mi.first_err.is_none() {
                                mi.first_err = Some(e);
                            }
                        }
                    }
                }
                mi.remaining = mi.remaining.saturating_sub(1);
                mi.remaining == 0
            } else {
                false
            };
            if !done {
                return None;
            }
            let mi = self.multi_reads.remove(&op_token).unwrap();
            let res = match mi.first_err {
                Some(e) => Err(e),
                None => {
                    let assembled = bytes::Bytes::from(mi.out);
                    self.verify_crc_if_tracked(mi.op_token, mi.expected_crc, &assembled)
                        .map(|()| assembled)
                }
            };
            return Some((mi.op_token, res));
        }
        let expected_crc = self.crc_check_reads.remove(&token);
        let res = result.and_then(|bytes| {
            self.verify_crc_if_tracked(token, expected_crc, &bytes)?;
            Ok(bytes)
        });
        Some((token, res))
    }

    /// Poll completed async reads, writes, metadata WAL/CoW writes, doorbells,
    /// and group-commit syncs into `out`.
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
        let mut copyouts = 0u64;

        for c in scratch.drain(..) {
            match c {
                DevCompletion::Read { token, result } => {
                    if let Some(rmw) = self.rmw_reads.remove(&token) {
                        let res = result.map(|buf| {
                            let len = buf.len();
                            bytes::Bytes::from_owner(AlignedOwner::new(Arc::new(buf), 0..len))
                        });
                        self.complete_rmw_head_read(rmw, res, out);
                        continue;
                    }
                    let slice_hint = self
                        .single_unaligned_reads
                        .get(&token)
                        .map(|s| (s.head, s.len));
                    let res = result.map(|buf| {
                        let len = buf.len();
                        let range = match slice_hint {
                            Some((h, l)) => h..h + l,
                            None => 0..len,
                        };
                        bytes::Bytes::from_owner(AlignedOwner::new(Arc::new(buf), range))
                    });
                    if let Some(single) = self.single_unaligned_reads.remove(&token) {
                        let checked = res.and_then(|bytes| {
                            self.verify_crc_if_tracked(
                                single.op_token,
                                single.expected_crc,
                                &bytes,
                            )?;
                            Ok(bytes)
                        });
                        out.push(ExtentCompletion::Read {
                            token: single.op_token,
                            result: checked,
                        });
                    } else if let Some((tok, r)) =
                        self.finish_read_cqe(token, res, &mut copyouts, None)
                    {
                        out.push(ExtentCompletion::Read {
                            token: tok,
                            result: r,
                        });
                    }
                }
                DevCompletion::ReadFixed { token, result } => {
                    if let Some(rmw) = self.rmw_reads.remove(&token) {
                        let res = result.map(|lease| {
                            let len = lease.as_slice().len();
                            bytes::Bytes::from_owner(FixedBufOwner::new(lease, 0..len))
                        });
                        self.complete_rmw_head_read(rmw, res, out);
                        continue;
                    }
                    let slice_hint = self
                        .single_unaligned_reads
                        .get(&token)
                        .map(|s| (s.head, s.len));
                    let res = result.map(|lease| {
                        let watermark = (lease.pool_class_slots() / 4)
                            .min(if lease.is_small() { 128 } else { 64 });
                        let len = lease.as_slice().len();
                        let range = match slice_hint {
                            Some((h, l)) => h..h + l,
                            None => 0..len,
                        };
                        if lease.pool_free_slots_for_class() < watermark {
                            let copied = bytes::Bytes::copy_from_slice(&lease.as_slice()[range]);
                            drop(lease);
                            copyouts += 1;
                            copied
                        } else {
                            bytes::Bytes::from_owner(FixedBufOwner::new(lease, range))
                        }
                    });
                    if let Some(single) = self.single_unaligned_reads.remove(&token) {
                        let checked = res.and_then(|bytes| {
                            self.verify_crc_if_tracked(
                                single.op_token,
                                single.expected_crc,
                                &bytes,
                            )?;
                            Ok(bytes)
                        });
                        out.push(ExtentCompletion::Read {
                            token: single.op_token,
                            result: checked,
                        });
                    } else if let Some((tok, r)) =
                        self.finish_read_cqe(token, res, &mut copyouts, None)
                    {
                        out.push(ExtentCompletion::Read {
                            token: tok,
                            result: r,
                        });
                    }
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
                            let kind = e.kind();
                            let raw = e.raw_os_error();
                            let msg = if raw.is_none() {
                                e.to_string()
                            } else {
                                String::new()
                            };
                            for extra in pw.extra_ops.iter_mut().rev() {
                                if let Some(mu) = extra.meta_update.take() {
                                    let ekey = (mu.shard, mu.pool_id, mu.chunk_id);
                                    let owned_blks = if pw.is_staging {
                                        mu.meta.block_extents.clone()
                                    } else {
                                        ExtentList::empty()
                                    };
                                    let err = match raw {
                                        Some(code) => io::Error::from_raw_os_error(code),
                                        None => io::Error::new(kind, msg.clone()),
                                    };
                                    self.pipeline_mark_result(
                                        ekey,
                                        extra.token,
                                        Err(err),
                                        owned_blks,
                                        Vec::new(),
                                        out,
                                    );
                                } else {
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
                            let owned_blks = if pw.is_staging {
                                pw.meta_update
                                    .as_ref()
                                    .map(|m| m.meta.block_extents.clone())
                                    .unwrap_or(ExtentList::empty())
                            } else {
                                pw.owned_blocks
                            };
                            if self.key_pipelines.contains_key(&pw.key) {
                                self.pipeline_mark_result(
                                    pw.key,
                                    op_token,
                                    Err(e),
                                    owned_blks,
                                    pw.owned_units,
                                    out,
                                );
                            } else {
                                if let Some(mu) = pw.meta_update {
                                    if !mu.is_delete {
                                        self.rollback_index_update(mu);
                                    }
                                }
                                if !owned_blks.is_empty() {
                                    self.zone_alloc
                                        .free_extents(&owned_blks, &mut self.unit_cache);
                                }
                                if !pw.owned_units.is_empty() {
                                    let _ = self.unit_cache.release(pw.owned_units);
                                }
                                out.push(ExtentCompletion::Write {
                                    token: op_token,
                                    result: Err(e),
                                });
                            }
                        }
                        None => {
                            self.unsynced_bytes =
                                self.unsynced_bytes.saturating_add(pw.aligned_bytes);
                            let mut owned_blks = if pw.is_staging {
                                pw.meta_update
                                    .as_ref()
                                    .map(|m| m.meta.block_extents.clone())
                                    .unwrap_or(ExtentList::empty())
                            } else {
                                pw.owned_blocks
                            };
                            let mut owned_units: Vec<UnitId> = pw.owned_units;
                            let mut in_pipeline = false;
                            if let Some(pipe) = self.key_pipelines.get_mut(&pw.key) {
                                if let Some(entry) =
                                    pipe.entries.iter_mut().find(|e| e.op_token == op_token)
                                {
                                    entry.meta_update = pw.meta_update.take();
                                    entry.owned_blocks = std::mem::replace(
                                        &mut owned_blks,
                                        ExtentList::empty(),
                                    );
                                    entry.owned_units = std::mem::take(&mut owned_units);
                                    in_pipeline = true;
                                }
                            }
                            if in_pipeline {
                                self.pipeline_mark_result(
                                    pw.key,
                                    op_token,
                                    Ok(()),
                                    ExtentList::empty(),
                                    Vec::new(),
                                    out,
                                );
                            } else if let Some(mu) = pw.meta_update.take() {
                                match self.apply_pending_meta_update(mu) {
                                    Ok(()) => out.push(ExtentCompletion::Write {
                                        token: op_token,
                                        result: Ok(pw.new_len),
                                    }),
                                    Err(e) => {
                                        if !owned_blks.is_empty() {
                                            self.zone_alloc
                                                .free_extents(&owned_blks, &mut self.unit_cache);
                                        }
                                        if !owned_units.is_empty() {
                                            let _ = self.unit_cache.release(owned_units);
                                        }
                                        out.push(ExtentCompletion::Write {
                                            token: op_token,
                                            result: Err(e),
                                        });
                                    }
                                }
                            } else {
                                out.push(ExtentCompletion::Write {
                                    token: op_token,
                                    result: Ok(pw.new_len),
                                });
                            }
                            for mut extra in pw.extra_ops {
                                if let Some(mu) = extra.meta_update.take() {
                                    let ekey = (mu.shard, mu.pool_id, mu.chunk_id);
                                    let e_blks = if pw.is_staging {
                                        mu.meta.block_extents.clone()
                                    } else {
                                        ExtentList::empty()
                                    };
                                    if let Some(pipe) = self.key_pipelines.get_mut(&ekey) {
                                        if let Some(entry) = pipe
                                            .entries
                                            .iter_mut()
                                            .find(|e| e.op_token == extra.token)
                                        {
                                            entry.meta_update = Some(mu);
                                            entry.owned_blocks = e_blks;
                                        }
                                        self.pipeline_mark_result(
                                            ekey,
                                            extra.token,
                                            Ok(()),
                                            ExtentList::empty(),
                                            Vec::new(),
                                            out,
                                        );
                                    } else {
                                        match self.apply_pending_meta_update(mu) {
                                            Ok(()) => out.push(ExtentCompletion::Write {
                                                token: extra.token,
                                                result: Ok(extra.new_len),
                                            }),
                                            Err(e) => {
                                                if !e_blks.is_empty() {
                                                    self.zone_alloc
                                                        .free_extents(&e_blks, &mut self.unit_cache);
                                                }
                                                out.push(ExtentCompletion::Write {
                                                    token: extra.token,
                                                    result: Err(e),
                                                });
                                            }
                                        }
                                    }
                                } else {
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
                                if self.cow_inflight.is_none() {
                                    let _ = self.maybe_kick_cow_flush();
                                }
                            }
                            Err(e) => {
                                self.abort_wal_seqs(shard_seqs);
                                self.retired_pending.extend(covered_retired);
                                Self::emit_err_for_ops(out, covered_ops, &e);
                            }
                        },
                        MetaIoKind::DelayedDataSync {
                            covered_bytes,
                            covered_retired,
                            mut staged_wal,
                            had_full,
                        } => match result {
                            Ok(()) => {
                                self.release_retired(covered_retired);
                                self.delayed_sync_failed
                                    .store(false, std::sync::atomic::Ordering::Release);
                                if !staged_wal.is_empty() || !self.pending_wal_writes.is_empty() {
                                    let batch_id = self.next_wal_batch_id;
                                    self.next_wal_batch_id =
                                        self.next_wal_batch_id.wrapping_add(1).max(1);
                                    self.pending_wal_writes.append(&mut staged_wal);
                                    let (submitted, err) = self.submit_wal_queue(false, batch_id);
                                    if !submitted.is_empty() {
                                        let wal_retired = std::mem::take(&mut self.retired_pending);
                                        self.wal_batch = Some(WalBatchInflight {
                                            batch_id,
                                            remaining_writes: submitted.len(),
                                            covered_ops: Vec::new(),
                                            covered_bytes: 0,
                                            covered_retired: wal_retired,
                                            shard_seqs: submitted,
                                            need_post_sync: false,
                                            used_dsync: false,
                                            has_deferred_wal: had_full,
                                            failed_dsync_writes: Vec::new(),
                                            first_err: err,
                                        });
                                        self.unsynced_bytes =
                                            self.unsynced_bytes.saturating_sub(covered_bytes);
                                        self.last_sync = std::time::Instant::now();
                                    } else if let Some(e) = err {
                                        self.delayed_sync_errors
                                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                        self.delayed_sync_failed
                                            .store(true, std::sync::atomic::Ordering::Release);
                                        self.last_delayed_sync_err = Some(e);
                                    } else {
                                        if !self.retired_pending.is_empty()
                                            && !self.has_dirty_wal_shards()
                                        {
                                            let retired = std::mem::take(&mut self.retired_pending);
                                            self.retired_awaiting_sync.extend(retired);
                                        }
                                        self.unsynced_bytes =
                                            self.unsynced_bytes.saturating_sub(covered_bytes);
                                        self.last_sync = std::time::Instant::now();
                                        if !self.has_dirty_wal_shards()
                                            && self.inflight_writes.is_empty()
                                        {
                                            self.dirty = false;
                                        }
                                    }
                                } else {
                                    if !self.retired_pending.is_empty() {
                                        let retired = std::mem::take(&mut self.retired_pending);
                                        self.retired_awaiting_sync.extend(retired);
                                    }
                                    self.unsynced_bytes =
                                        self.unsynced_bytes.saturating_sub(covered_bytes);
                                    self.last_sync = std::time::Instant::now();
                                    if !self.has_dirty_wal_shards()
                                        && self.inflight_writes.is_empty()
                                    {
                                        self.dirty = false;
                                    }
                                }
                            }
                            Err(e) => {
                                while let Some(pw) = staged_wal.pop_back() {
                                    self.pending_wal_writes.push_front(pw);
                                }
                                self.retired_awaiting_sync.extend(covered_retired);
                                self.delayed_sync_errors
                                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                self.delayed_sync_failed
                                    .store(true, std::sync::atomic::Ordering::Release);
                                self.last_delayed_sync_err = Some(e);
                            }
                        },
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
                                            format!("shard {shard} missing during CowPageSync"),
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
                DevCompletion::Poll { token, result: _ } => {
                    if let Some(MetaIoKind::UnitDoorbell) = self.meta_ops.remove(&token) {
                        self.doorbell_armed = false;
                        self.unit_cache.clear_sleep_and_drain_fd();
                    }
                }
            }
        }
        self.dev_scratch = scratch;
        self.read_fixed_copyout_ops += copyouts;
    }

    /// Poll completed async reads from this store's `BlockDevice` into `out`,
    /// reusing the store's internal completion scratch buffer.
    pub fn poll_read_completions_into(&mut self, out: &mut Vec<(u64, io::Result<bytes::Bytes>)>) {
        if !self.staging_reads.is_empty() {
            for (token, data) in self.staging_reads.drain(..) {
                out.push((token, Ok(data)));
            }
        }
        let mut scratch = std::mem::take(&mut self.dev_scratch);
        self.dev.poll_completions_into(&mut scratch);
        let mut copyouts = 0u64;
        let mut keep = Vec::new();
        for c in scratch.drain(..) {
            match c {
                DevCompletion::Read { token, result } => {
                    if self.rmw_reads.contains_key(&token) {
                        keep.push(DevCompletion::Read { token, result });
                        continue;
                    }
                    let slice_hint = self
                        .single_unaligned_reads
                        .get(&token)
                        .map(|s| (s.head, s.len));
                    let res = result.map(|buf| {
                        let len = buf.len();
                        let range = match slice_hint {
                            Some((h, l)) => h..h + l,
                            None => 0..len,
                        };
                        bytes::Bytes::from_owner(AlignedOwner::new(Arc::new(buf), range))
                    });
                    if let Some(single) = self.single_unaligned_reads.remove(&token) {
                        let checked = res.and_then(|bytes| {
                            self.verify_crc_if_tracked(
                                single.op_token,
                                single.expected_crc,
                                &bytes,
                            )?;
                            Ok(bytes)
                        });
                        out.push((single.op_token, checked));
                    } else if let Some(pair) = self.finish_read_cqe(token, res, &mut copyouts, None)
                    {
                        out.push(pair);
                    }
                }
                DevCompletion::ReadFixed { token, result } => {
                    if self.rmw_reads.contains_key(&token) {
                        keep.push(DevCompletion::ReadFixed { token, result });
                        continue;
                    }
                    let slice_hint = self
                        .single_unaligned_reads
                        .get(&token)
                        .map(|s| (s.head, s.len));
                    let res = result.map(|lease| {
                        let watermark = (lease.pool_class_slots() / 4)
                            .min(if lease.is_small() { 128 } else { 64 });
                        let len = lease.as_slice().len();
                        let range = match slice_hint {
                            Some((h, l)) => h..h + l,
                            None => 0..len,
                        };
                        if lease.pool_free_slots_for_class() < watermark {
                            let copied = bytes::Bytes::copy_from_slice(&lease.as_slice()[range]);
                            drop(lease);
                            copyouts += 1;
                            copied
                        } else {
                            bytes::Bytes::from_owner(FixedBufOwner::new(lease, range))
                        }
                    });
                    if let Some(single) = self.single_unaligned_reads.remove(&token) {
                        let checked = res.and_then(|bytes| {
                            self.verify_crc_if_tracked(
                                single.op_token,
                                single.expected_crc,
                                &bytes,
                            )?;
                            Ok(bytes)
                        });
                        out.push((single.op_token, checked));
                    } else if let Some(pair) = self.finish_read_cqe(token, res, &mut copyouts, None)
                    {
                        out.push(pair);
                    }
                }
                other => keep.push(other),
            }
        }
        scratch.extend(keep);
        self.dev_scratch = scratch;
        self.read_fixed_copyout_ops += copyouts;
    }
}
