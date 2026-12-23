//! Async WAL batch submission, retry, and completion helpers for [`LsmShard`].

use std::collections::HashSet;

use cnode::ProtectionSpec;
use morze_log::{
    encode_into, PreparedAppend, DEFAULT_MAX_RPC_BYTES, DEFAULT_MAX_SEGMENT_BYTES, HEADER_LEN,
};
use morze_snode_client::{
    AsyncSnodeClient, AsyncSnodeOpId, SnodeClientError, CODE_SEALED, CODE_STALE_EPOCH,
};

use crate::lsm_shard::wal_apply::{
    apply_and_mirror_wal_op, wal_op_depends_on_tainted, wal_op_tainted_targets,
};
use crate::lsm_shard::{
    BatchOutcome, InFlightBatch, LsmShard, PendingMutation, ReplyTarget, ShardReply,
};
use crate::shard_table::InodeId;
use crate::wire::{CODE_FS_ERR, CODE_NOT_OWNER};

/// Result of attempting to flush a shard's next WAL batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchFlushOutcome {
    /// Batch submitted to `AsyncSnodeClient` with the returned op ID.
    Submitted(AsyncSnodeOpId),
    /// The active WAL segment lacks room for the head mutation (and is non-empty).
    SegmentFull,
    /// The head mutation exceeds `DEFAULT_MAX_RPC_BYTES` after `morze_log` framing
    /// (or cannot fit in an empty segment) and must be failed rather than rolled.
    RecordTooLarge,
    /// Nothing was submitted (already in flight, empty queue, or no log writer).
    Idle,
}

impl LsmShard {
    pub fn try_flush_next_batch(
        &mut self,
        snode: &mut AsyncSnodeClient,
        now_ms: u64,
    ) -> Result<BatchFlushOutcome, SnodeClientError> {
        if self.pending_batch.is_some() || self.next_batch.is_empty() {
            return Ok(BatchFlushOutcome::Idle);
        }
        let Some(writer) = self.engine.log_writer.as_ref() else {
            return Ok(BatchFlushOutcome::Idle);
        };
        let Some(seg) = writer.manifest().segments.last() else {
            return Ok(BatchFlushOutcome::Idle);
        };
        let pool_id = seg.pool_id;
        let chunk_id = seg.chunk_id;
        let epoch = writer.epoch();
        let base_lsn = writer.next_lsn();
        let expected_offset = self.engine.active_wal_offset();

        self.frame_buf.clear();
        let mut take_count = 0usize;
        for (idx, m) in self.next_batch.iter().enumerate() {
            let framed_len = HEADER_LEN.saturating_add(m.wal_bytes.len());
            if framed_len > DEFAULT_MAX_RPC_BYTES
                || (expected_offset == 0 && (framed_len as u64) >= DEFAULT_MAX_SEGMENT_BYTES)
            {
                if take_count == 0 {
                    self.frame_buf.clear();
                    return Ok(BatchFlushOutcome::RecordTooLarge);
                }
                break;
            }
            let before = self.frame_buf.len();
            if let Err(err) =
                encode_into(&mut self.frame_buf, epoch, base_lsn + idx as u64, &m.wal_bytes)
            {
                self.frame_buf.clear();
                return Err(SnodeClientError::Submit(format!(
                    "encode WAL batch record failed: {err}"
                )));
            }
            if self.frame_buf.len() > DEFAULT_MAX_RPC_BYTES
                || expected_offset.saturating_add(self.frame_buf.len() as u64)
                    >= DEFAULT_MAX_SEGMENT_BYTES
            {
                self.frame_buf.truncate(before);
                break;
            }
            take_count += 1;
        }
        if take_count == 0 {
            self.frame_buf.clear();
            let first_len = HEADER_LEN.saturating_add(self.next_batch[0].wal_bytes.len());
            if first_len > DEFAULT_MAX_RPC_BYTES
                || (expected_offset == 0 && (first_len as u64) >= DEFAULT_MAX_SEGMENT_BYTES)
            {
                return Ok(BatchFlushOutcome::RecordTooLarge);
            }
            return Ok(BatchFlushOutcome::SegmentFull);
        }

        let op_id = match snode.submit_append_replicated(
            pool_id,
            chunk_id,
            expected_offset,
            &self.frame_buf,
            &self.wal_prot,
            now_ms,
        ) {
            Ok(id) => id,
            Err(err) => {
                self.frame_buf.clear();
                return Err(err);
            }
        };
        let frame = std::mem::take(&mut self.frame_buf);
        let prepared = PreparedAppend {
            pool_id,
            chunk_id,
            expected_offset,
            frame,
            lsn: base_lsn + (take_count as u64) - 1,
        };
        let mutations: Vec<PendingMutation> = self.next_batch.drain(..take_count).collect();
        self.pending_batch = Some(InFlightBatch {
            op_id,
            mutations,
            prepared,
            retried: false,
        });
        Ok(BatchFlushOutcome::Submitted(op_id))
    }

    pub fn retry_pending_on_new_segment(
        &mut self,
        snode: &mut AsyncSnodeClient,
        now_ms: u64,
    ) -> Result<BatchFlushOutcome, SnodeClientError> {
        let Some(batch) = self.pending_batch.take() else {
            return Ok(BatchFlushOutcome::Idle);
        };
        if batch.retried {
            self.pending_batch = Some(batch);
            return Ok(BatchFlushOutcome::Idle);
        }
        let Some(writer) = self.engine.log_writer.as_ref() else {
            self.prepend_next_batch(batch.mutations);
            return Ok(BatchFlushOutcome::Idle);
        };
        let Some(seg) = writer.manifest().segments.last() else {
            self.prepend_next_batch(batch.mutations);
            return Ok(BatchFlushOutcome::Idle);
        };
        let pool_id = seg.pool_id;
        let chunk_id = seg.chunk_id;
        let epoch = writer.epoch();
        let base_lsn = writer.next_lsn();
        let expected_offset = self.engine.active_wal_offset();

        self.frame_buf.clear();
        for (idx, m) in batch.mutations.iter().enumerate() {
            let framed_len = HEADER_LEN.saturating_add(m.wal_bytes.len());
            if framed_len > DEFAULT_MAX_RPC_BYTES
                || (expected_offset == 0 && (framed_len as u64) >= DEFAULT_MAX_SEGMENT_BYTES)
            {
                self.frame_buf.clear();
                self.prepend_next_batch(batch.mutations);
                return Ok(BatchFlushOutcome::RecordTooLarge);
            }
            if let Err(err) =
                encode_into(&mut self.frame_buf, epoch, base_lsn + idx as u64, &m.wal_bytes)
            {
                self.frame_buf.clear();
                self.prepend_next_batch(batch.mutations);
                return Err(SnodeClientError::Submit(format!(
                    "encode WAL retry record failed: {err}"
                )));
            }
            if self.frame_buf.len() > DEFAULT_MAX_RPC_BYTES
                || expected_offset.saturating_add(self.frame_buf.len() as u64)
                    >= DEFAULT_MAX_SEGMENT_BYTES
            {
                self.frame_buf.clear();
                self.prepend_next_batch(batch.mutations);
                return Ok(if idx == 0 && expected_offset > 0 {
                    BatchFlushOutcome::SegmentFull
                } else {
                    BatchFlushOutcome::Idle
                });
            }
        }
        let op_id = match snode.submit_append_replicated(
            pool_id,
            chunk_id,
            expected_offset,
            &self.frame_buf,
            &self.wal_prot,
            now_ms,
        ) {
            Ok(id) => id,
            Err(err) => {
                self.frame_buf.clear();
                self.prepend_next_batch(batch.mutations);
                return Err(err);
            }
        };
        let frame = std::mem::take(&mut self.frame_buf);
        let lsn = base_lsn + (batch.mutations.len() as u64).saturating_sub(1);
        let prepared = PreparedAppend {
            pool_id,
            chunk_id,
            expected_offset,
            frame,
            lsn,
        };
        self.pending_batch = Some(InFlightBatch {
            op_id,
            mutations: batch.mutations,
            prepared,
            retried: true,
        });
        Ok(BatchFlushOutcome::Submitted(op_id))
    }

    fn prepend_next_batch(&mut self, mut mutations: Vec<PendingMutation>) {
        if !self.next_batch.is_empty() {
            mutations.append(&mut self.next_batch);
        }
        self.next_batch = mutations;
    }

    pub fn complete_pending_ok(&mut self, new_len: u64) -> BatchOutcome {
        let Some(batch) = self.pending_batch.take() else {
            return BatchOutcome {
                replies: Vec::new(),
                evict_shard: false,
                lsm_mirror_errors: 0,
            };
        };

        let mut replies = std::mem::take(&mut self.replies_buf);
        replies.clear();
        let base_lsn = batch
            .prepared
            .lsn
            .saturating_sub(batch.mutations.len().saturating_sub(1) as u64);
        let record_count = batch.mutations.len() as u64;
        let mut mirror_errors = 0u64;
        for (idx, m) in batch.mutations.into_iter().enumerate() {
            let lsn = base_lsn + idx as u64;
            if apply_and_mirror_wal_op(
                &mut self.engine,
                &mut self.hot_cache,
                self.lsm.as_mut(),
                lsn,
                &m.op,
            )
            .is_err()
            {
                self.lsm_mirror_errors = self.lsm_mirror_errors.saturating_add(1);
                self.lsm_degraded = true;
                mirror_errors = mirror_errors.saturating_add(1);
            }
            let payload = morze_lfs_proto::rpc_codec::encode_fs_response(&m.response);
            replies.push((m.target, ShardReply::ok(payload)));
        }
        self.engine.applied_lsn = batch.prepared.lsn + 1;
        let mut writer_poisoned = false;
        if let Some(writer) = self.engine.log_writer.as_mut() {
            if writer
                .commit_prepared_batch(&batch.prepared, record_count, new_len)
                .is_err()
            {
                writer_poisoned = true;
            }
        }
        self.frame_buf = batch.prepared.frame;
        self.frame_buf.clear();
        if self.next_batch.is_empty() {
            self.virtual_next_inode = None;
            self.overlay_inodes.clear();
            self.overlay_dirents.clear();
        } else {
            self.rebuild_overlay();
        }
        let evict_shard = writer_poisoned || (mirror_errors > 0 && self.max_cached_inodes.is_some());
        BatchOutcome {
            replies,
            evict_shard,
            lsm_mirror_errors: mirror_errors,
        }
    }

    pub fn complete_pending_err(&mut self, err: &SnodeClientError) -> BatchOutcome {
        let Some(batch) = self.pending_batch.take() else {
            return BatchOutcome {
                replies: Vec::new(),
                evict_shard: false,
                lsm_mirror_errors: 0,
            };
        };
        let is_fenced = matches!(
            err,
            SnodeClientError::Rpc {
                code: CODE_SEALED | CODE_STALE_EPOCH,
                ..
            } | SnodeClientError::AllReplicasFailed {
                last_status_code: Some(CODE_SEALED | CODE_STALE_EPOCH),
                ..
            }
        );
        let code = if is_fenced {
            CODE_NOT_OWNER
        } else {
            CODE_FS_ERR
        };
        let msg = err.to_string();
        let mut replies = std::mem::take(&mut self.replies_buf);
        replies.clear();
        let mut tainted_inodes = HashSet::new();
        let mut tainted_dirents = HashSet::new();
        let mut tainted_removed_from_dirs = HashSet::new();
        for m in batch.mutations {
            if !is_fenced {
                wal_op_tainted_targets(
                    &m.op,
                    &mut tainted_inodes,
                    &mut tainted_dirents,
                    &mut tainted_removed_from_dirs,
                );
            }
            replies.push((m.target, ShardReply::err(code, msg.clone())));
        }
        if !is_fenced && !self.next_batch.is_empty() {
            let dep_msg = format!("dependency in previous WAL batch failed: {msg}");
            self.drain_dependent_next_batch(
                &mut tainted_inodes,
                &mut tainted_dirents,
                &mut tainted_removed_from_dirs,
                code,
                &dep_msg,
                &mut replies,
            );
        }
        self.frame_buf = batch.prepared.frame;
        self.frame_buf.clear();
        if self.next_batch.is_empty() {
            self.virtual_next_inode = None;
            self.overlay_inodes.clear();
            self.overlay_dirents.clear();
        } else {
            self.rebuild_overlay();
        }
        BatchOutcome {
            replies,
            evict_shard: is_fenced,
            lsm_mirror_errors: 0,
        }
    }

    fn drain_dependent_next_batch(
        &mut self,
        tainted_inodes: &mut HashSet<InodeId>,
        tainted_dirents: &mut HashSet<(InodeId, String)>,
        tainted_removed_from_dirs: &mut HashSet<InodeId>,
        code: u16,
        msg: &str,
        replies: &mut Vec<(ReplyTarget, ShardReply)>,
    ) {
        let mut kept = Vec::with_capacity(self.next_batch.len());
        for m in self.next_batch.drain(..) {
            if wal_op_depends_on_tainted(
                &m.op,
                tainted_inodes,
                tainted_dirents,
                tainted_removed_from_dirs,
            ) {
                wal_op_tainted_targets(
                    &m.op,
                    tainted_inodes,
                    tainted_dirents,
                    tainted_removed_from_dirs,
                );
                replies.push((m.target, ShardReply::err(code, msg.to_string())));
            } else {
                kept.push(m);
            }
        }
        self.next_batch = kept;
    }

    /// Fail the head mutation in `next_batch` (and any transitively dependent
    /// queued mutations) when it exceeds the maximum WAL record size.
    pub fn fail_oversized_head_mutation(
        &mut self,
        code: u16,
        msg: &str,
    ) -> Vec<(ReplyTarget, ShardReply)> {
        if self.next_batch.is_empty() {
            return Vec::new();
        }
        let head = self.next_batch.remove(0);
        let mut replies = Vec::new();
        let mut tainted_inodes = HashSet::new();
        let mut tainted_dirents = HashSet::new();
        let mut tainted_removed_from_dirs = HashSet::new();
        wal_op_tainted_targets(
            &head.op,
            &mut tainted_inodes,
            &mut tainted_dirents,
            &mut tainted_removed_from_dirs,
        );
        replies.push((head.target, ShardReply::err(code, msg.to_string())));
        if !self.next_batch.is_empty() {
            self.drain_dependent_next_batch(
                &mut tainted_inodes,
                &mut tainted_dirents,
                &mut tainted_removed_from_dirs,
                code,
                msg,
                &mut replies,
            );
        }
        if self.next_batch.is_empty() {
            self.virtual_next_inode = None;
            self.overlay_inodes.clear();
            self.overlay_dirents.clear();
        } else {
            self.rebuild_overlay();
        }
        replies
    }

    pub fn fail_all_pending(&mut self, code: u16, msg: &str) -> Vec<(ReplyTarget, ShardReply)> {
        let mut replies = std::mem::take(&mut self.replies_buf);
        replies.clear();
        if let Some(batch) = self.pending_batch.take() {
            for m in batch.mutations {
                replies.push((m.target, ShardReply::err(code, msg.to_string())));
            }
            self.frame_buf = batch.prepared.frame;
            self.frame_buf.clear();
        }
        for m in self.next_batch.drain(..) {
            replies.push((m.target, ShardReply::err(code, msg.to_string())));
        }
        self.virtual_next_inode = None;
        self.overlay_inodes.clear();
        self.overlay_dirents.clear();
        replies
    }

    pub fn wal_protection(&self) -> &ProtectionSpec {
        &self.wal_prot
    }
}
