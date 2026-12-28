//! Single-lane `ShardWalSink` writing `MDBC` v2 frames into `morze-log` segments.

use std::cell::UnsafeCell;
use std::sync::Arc;

use morze_log::{
    derive_chunk_id as derive_log_chunk_id, encode_into as encode_log_into,
    encode_manifest as encode_log_manifest, LogManifest, SegmentMeta,
};
use morzedb_turso_lsm::store::WalSink;

use crate::cluster::ClusterMetaStore;
use crate::meta::ShardZero;

pub(super) struct ShardWalInner {
    shard_id: u64,
    pool_id: u32,
    node_id: u64,
    epoch: u64,
    max_segment_bytes: u64,
    replaying: bool,
    pub(super) needs_seal: bool,
    manifest: LogManifest,
    manifest_gen: u64,
    next_lsn: u64,
    active_offset: u64,
    pending_frames: Vec<Vec<u8>>,
    scratch: Vec<u8>,
    cluster_store: Arc<dyn ClusterMetaStore>,
    shard_zero: ShardZero,
    log_manifest_chunk_id: u128,
    frames_committed: u64,
    on_commit_cb: Option<u64>,
}

impl ShardWalInner {
    fn log_name(&self) -> String {
        format!("shard-{}", self.shard_id)
    }

    fn persist_manifest(&mut self) -> Result<u128, String> {
        let next_gen = self.manifest_gen.saturating_add(1);
        let lm_chunk_id = derive_log_chunk_id(
            self.node_id,
            self.epoch.max(1),
            next_gen,
            &format!("manifest-{}", self.shard_id),
        );
        let encoded = encode_log_manifest(&self.manifest)
            .map_err(|e| format!("encode shard {} log manifest: {e}", self.shard_id))?;
        self.cluster_store.put_chunk(lm_chunk_id, encoded)?;
        let lm_store = self.shard_zero.log_manifest_store();
        lm_store.put_durable(
            self.shard_id,
            lm_chunk_id,
            next_gen,
            self.cluster_store.as_ref(),
        )?;
        self.manifest_gen = next_gen;
        self.log_manifest_chunk_id = lm_chunk_id;
        Ok(lm_chunk_id)
    }

    fn retire_active_segment(&mut self) -> Result<(), String> {
        if let Some(idx) = self.manifest.segments.iter().rposition(|s| !s.sealed) {
            let cid = self.manifest.segments[idx].chunk_id;
            let best_len = self
                .cluster_store
                .seal_chunk_opt(cid, self.epoch.max(1))
                .ok()
                .flatten()
                .unwrap_or(self.manifest.segments[idx].byte_len);
            let prev_byte_len = self.manifest.segments[idx].byte_len;
            let prev_sealed = self.manifest.segments[idx].sealed;
            let prev_offset = self.active_offset;
            let prev_needs_seal = self.needs_seal;
            self.manifest.segments[idx].byte_len = best_len;
            self.manifest.segments[idx].sealed = true;
            self.active_offset = 0;
            self.needs_seal = false;
            if let Err(e) = self.persist_manifest() {
                self.manifest.segments[idx].byte_len = prev_byte_len;
                self.manifest.segments[idx].sealed = prev_sealed;
                self.active_offset = prev_offset;
                self.needs_seal = prev_needs_seal;
                return Err(e);
            }
        }
        Ok(())
    }

    fn ensure_active_segment(&mut self) -> Result<(u128, usize), String> {
        if self.needs_seal {
            if self.seal_active_segment().is_err() {
                // Force rotation to a new segment without reusing the old offset.
                self.retire_active_segment()?;
            } else {
                self.needs_seal = false;
            }
        }
        if let Some(idx) = self.manifest.segments.iter().rposition(|s| !s.sealed) {
            let cid = self.manifest.segments[idx].chunk_id;
            return Ok((cid, idx));
        }
        let seg_id = self.manifest.next_seg_id;
        let log_name = self.log_name();
        let chunk_id = derive_log_chunk_id(self.node_id, self.epoch.max(1), seg_id, &log_name);
        self.manifest.next_seg_id = seg_id.saturating_add(1);
        self.manifest.segments.push(SegmentMeta {
            seg_id,
            pool_id: self.pool_id,
            chunk_id,
            start_lsn: self.next_lsn,
            end_lsn: None,
            byte_len: 0,
            sealed: false,
        });
        if let Err(e) = self.persist_manifest() {
            self.manifest.segments.pop();
            self.manifest.next_seg_id = seg_id;
            return Err(e);
        }
        self.active_offset = 0;
        Ok((chunk_id, self.manifest.segments.len() - 1))
    }

    fn seal_active_segment(&mut self) -> Result<bool, String> {
        let Some(idx) = self.manifest.segments.iter().rposition(|s| !s.sealed) else {
            self.needs_seal = false;
            return Ok(false);
        };
        let cid = self.manifest.segments[idx].chunk_id;
        let sealed_len = self
            .cluster_store
            .seal_chunk_opt(cid, self.epoch.max(1))?
            .unwrap_or(self.manifest.segments[idx].byte_len);
        self.manifest.segments[idx].byte_len = sealed_len;
        self.manifest.segments[idx].sealed = true;
        self.active_offset = 0;
        self.needs_seal = false;
        self.persist_manifest()?;
        Ok(true)
    }

    fn flush_pending(&mut self) -> Result<usize, String> {
        if self.pending_frames.is_empty() {
            return Ok(0);
        }
        let count = self.pending_frames.len();
        let first_lsn = self.next_lsn;
        self.scratch.clear();
        for (i, frame) in self.pending_frames.iter().enumerate() {
            let lsn = first_lsn.saturating_add(i as u64);
            if let Err(e) = encode_log_into(&mut self.scratch, self.epoch.max(1), lsn, frame) {
                self.pending_frames.clear();
                self.scratch.clear();
                return Err(format!("encode morze-log record: {e}"));
            }
        }
        let (chunk_id, active_idx) = match self.ensure_active_segment() {
            Ok(v) => v,
            Err(e) => {
                self.pending_frames.clear();
                self.scratch.clear();
                return Err(e);
            }
        };
        let new_len = match self
            .cluster_store
            .append_chunk(chunk_id, self.active_offset, &self.scratch)
        {
            Ok(len) => len,
            Err(e) => {
                self.pending_frames.clear();
                self.scratch.clear();
                // Retire the active segment so subsequent writes never reuse a
                // potentially dirty or partially written `active_offset`.
                if let Err(re) = self.retire_active_segment() {
                    return Err(format!("{e}; retire_active_segment failed: {re}"));
                }
                return Err(e);
            }
        };
        let last_lsn = first_lsn.saturating_add((count as u64).saturating_sub(1));
        self.active_offset = new_len;
        self.manifest.segments[active_idx].byte_len = new_len;
        self.manifest.segments[active_idx].end_lsn = Some(last_lsn);
        self.next_lsn = last_lsn.saturating_add(1);
        self.frames_committed = self.frames_committed.saturating_add(count as u64);
        self.on_commit_cb = Some(last_lsn);
        self.pending_frames.clear();
        self.scratch.clear();

        // Opportunistic post-append seal must NOT fail a durably appended commit.
        if self.active_offset >= self.max_segment_bytes {
            if self.seal_active_segment().is_err() {
                self.needs_seal = true;
            }
        }
        Ok(count)
    }
}

/// Lock-free single-lane `WalSink` writing `MDBC` v2 frames into `morze-log`
/// segments backed by [`ClusterMetaStore::append_chunk`].
///
/// # Safety
/// Owned and accessed exclusively on one lane thread (matching `LaneRowEngine`).
pub(super) struct ShardWalSink {
    inner: UnsafeCell<ShardWalInner>,
    in_use: UnsafeCell<bool>,
}

// SAFETY: Strictly single-lane ownership, mirroring `LaneStateCell` in `turso-lsm`.
unsafe impl Send for ShardWalSink {}
unsafe impl Sync for ShardWalSink {}

struct WalBorrowGuard<'a>(&'a mut bool);

impl Drop for WalBorrowGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        *self.0 = false;
    }
}

pub(super) struct ReplayGuard<'a>(&'a ShardWalSink);

impl<'a> ReplayGuard<'a> {
    pub(super) fn new(sink: &'a ShardWalSink) -> Self {
        sink.set_replaying(true);
        Self(sink)
    }
}

impl Drop for ReplayGuard<'_> {
    fn drop(&mut self) {
        self.0.set_replaying(false);
    }
}

impl ShardWalSink {
    pub(super) fn new(
        shard_id: u64,
        pool_id: u32,
        node_id: u64,
        epoch: u64,
        max_segment_bytes: u64,
        cluster_store: Arc<dyn ClusterMetaStore>,
        shard_zero: ShardZero,
    ) -> Self {
        let log_name = format!("shard-{shard_id}");
        Self {
            inner: UnsafeCell::new(ShardWalInner {
                shard_id,
                pool_id,
                node_id,
                epoch,
                max_segment_bytes: max_segment_bytes.max(1024),
                replaying: false,
                needs_seal: false,
                manifest: LogManifest {
                    log_name,
                    epoch,
                    next_seg_id: 1,
                    trimmed_lsn: 0,
                    segments: Vec::new(),
                },
                manifest_gen: 0,
                next_lsn: 1,
                active_offset: 0,
                pending_frames: Vec::new(),
                scratch: Vec::new(),
                cluster_store,
                shard_zero,
                log_manifest_chunk_id: 0,
                frames_committed: 0,
                on_commit_cb: None,
            }),
            in_use: UnsafeCell::new(false),
        }
    }

    #[inline]
    pub(super) fn with_inner_mut<R>(&self, f: impl FnOnce(&mut ShardWalInner) -> R) -> R {
        // SAFETY: Single-lane ownership contract guarantees exclusive thread access.
        let in_use = unsafe { &mut *self.in_use.get() };
        assert!(!*in_use, "ShardWalSink re-entrant access on same lane");
        *in_use = true;
        let _guard = WalBorrowGuard(in_use);
        let st = unsafe { &mut *self.inner.get() };
        f(st)
    }

    fn set_replaying(&self, replaying: bool) {
        self.with_inner_mut(|st| {
            st.replaying = replaying;
        });
    }

    #[allow(dead_code)]
    fn set_epoch(&self, epoch: u64) {
        self.with_inner_mut(|st| {
            st.epoch = epoch;
            st.manifest.epoch = epoch;
        });
    }

    pub(super) fn restore_manifest(
        &self,
        manifest: LogManifest,
        manifest_gen: u64,
        lm_chunk_id: u128,
        next_lsn: u64,
    ) {
        self.with_inner_mut(|st| {
            st.manifest = manifest;
            st.manifest_gen = manifest_gen;
            st.log_manifest_chunk_id = lm_chunk_id;
            st.next_lsn = st.next_lsn.max(next_lsn);
            st.active_offset = 0;
            st.needs_seal = st.manifest.segments.iter().any(|s| !s.sealed);
        });
    }

    #[allow(dead_code)]
    fn enqueue_frame(&self, frame: Vec<u8>) {
        self.with_inner_mut(|st| {
            st.pending_frames.push(frame);
        });
    }

    pub(super) fn flush_group(&self) -> Result<usize, String> {
        self.with_inner_mut(|st| st.flush_pending())
    }

    pub(super) fn seal_active_segment(&self) -> Result<bool, String> {
        self.with_inner_mut(|st| {
            let _ = st.flush_pending()?;
            st.seal_active_segment()
        })
    }

    pub(super) fn seal_all_segments(&self) -> Result<usize, String> {
        self.with_inner_mut(|st| {
            let _ = st.flush_pending()?;
            let mut sealed = 0usize;
            for seg in &mut st.manifest.segments {
                if !seg.sealed {
                    let len = st
                        .cluster_store
                        .seal_chunk_opt(seg.chunk_id, st.epoch.max(1))?
                        .unwrap_or(seg.byte_len);
                    seg.byte_len = len;
                    seg.sealed = true;
                    sealed += 1;
                }
            }
            if sealed > 0 {
                st.active_offset = 0;
                st.needs_seal = false;
                st.persist_manifest()?;
            }
            Ok(sealed)
        })
    }

    pub(super) fn take_frames_committed(&self) -> u64 {
        self.with_inner_mut(|st| {
            let n = st.frames_committed;
            st.frames_committed = 0;
            n
        })
    }

    #[allow(dead_code)]
    fn log_manifest_chunk_id(&self) -> u128 {
        self.with_inner_mut(|st| st.log_manifest_chunk_id)
    }
}

impl WalSink for ShardWalSink {
    fn append(&self, frame: &[u8]) -> Result<(), String> {
        self.with_inner_mut(|st| {
            if st.replaying {
                return Ok(());
            }
            st.pending_frames.push(frame.to_vec());
            st.flush_pending()?;
            Ok(())
        })
    }
}
