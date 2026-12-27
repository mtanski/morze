//! WAL segment append/roll/list/replay/trim and deferred unlink GC queue for
//! [`LfsShardStorage`].

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

use morze_lsm::LsmEngine;
use morzedb_turso_lsm::{decode_batch_ref, replay_frames_into_lsm_state, MAX_BATCH_BYTES};

use crate::backend::{DbFsBackend, DbStorageError};
use crate::paths::{shard_manifest_ptr_key, shard_wal_dir, shard_wal_path};
use crate::shard_storage::{ActiveWalSeg, LfsShardStorage};
use crate::shard_storage_codec::ShardManifestPtr;

const WAL_RECORD_HEADER_LEN: usize = 4;
const UNLINK_BASE_BACKOFF_MS: u64 = 50;
const UNLINK_MAX_BACKOFF_MS: u64 = 60_000;

/// One WAL segment entry discovered under a shard's `wal/` directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalSegmentInfo {
    pub seg_seq: u64,
    pub path: String,
}

/// Summary of WAL replay into an [`LsmEngine`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WalReplayReport {
    pub segments_replayed: usize,
    pub frames_replayed: usize,
    pub frames_skipped: usize,
    pub ops_applied: usize,
    pub highest_seg_seq: u64,
    pub last_tx_seq: u64,
    pub truncated_tail_ignored: bool,
}

/// Summary of obsolete WAL segment trimming.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WalTrimReport {
    pub trimmed_segments: Vec<u64>,
    pub failed_segments: Vec<(u64, String)>,
}

#[derive(Debug, Clone)]
struct PendingUnlink {
    path: String,
    eligible_at_ms: u64,
    next_attempt_ms: u64,
    attempts: u32,
}

/// Grace-windowed deferred unlink queue with exponential backoff rotation so
/// transient failures never head-of-line block newer eligible paths.
#[derive(Debug, Default)]
pub struct DeferredUnlinkQueue {
    entries: VecDeque<PendingUnlink>,
}

impl DeferredUnlinkQueue {
    pub fn new() -> Self {
        Self::default()
    }

    /// Enqueue `path` to become eligible for unlink at `committed_at_ms + grace_ms`.
    pub fn push(&mut self, path: String, committed_at_ms: u64, grace_ms: u64) {
        let eligible_at_ms = committed_at_ms.saturating_add(grace_ms);
        self.entries.push_back(PendingUnlink {
            path,
            eligible_at_ms,
            next_attempt_ms: eligible_at_ms,
            attempts: 0,
        });
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Attempt to unlink up to `budget` eligible entries ready at `now_ms`.
    /// Returns the number of entries removed (unlinked or already absent).
    pub fn drain(&mut self, backend: &dyn DbFsBackend, now_ms: u64, budget: usize) -> usize {
        if budget == 0 || self.entries.is_empty() {
            return 0;
        }
        let max_scan = self.entries.len();
        let mut attempted = 0usize;
        let mut removed = 0usize;
        let mut scanned = 0usize;

        while scanned < max_scan && attempted < budget {
            let Some(mut item) = self.entries.pop_front() else {
                break;
            };
            scanned += 1;
            if now_ms < item.eligible_at_ms || now_ms < item.next_attempt_ms {
                self.entries.push_back(item);
                continue;
            }
            attempted += 1;
            match backend.unlink_and_gc(&item.path) {
                Ok(()) | Err(DbStorageError::NotFound(_)) => {
                    removed += 1;
                }
                Err(_) => {
                    item.attempts = item.attempts.saturating_add(1);
                    let shift = item.attempts.saturating_sub(1).min(10);
                    let backoff = UNLINK_BASE_BACKOFF_MS
                        .saturating_mul(1u64 << shift)
                        .min(UNLINK_MAX_BACKOFF_MS);
                    item.next_attempt_ms = now_ms.saturating_add(backoff);
                    self.entries.push_back(item);
                }
            }
        }
        removed
    }
}

impl LfsShardStorage {
    pub(crate) fn shard_wal_lock(&self, shard_id: u64) -> Result<Arc<Mutex<()>>, DbStorageError> {
        let mut st = self
            .state
            .lock()
            .map_err(|_| DbStorageError::Io("storage state lock poisoned".to_string()))?;
        Ok(Arc::clone(
            st.wal_locks
                .entry(shard_id)
                .or_insert_with(|| Arc::new(Mutex::new(()))),
        ))
    }

    /// Append a length-prefixed `MDBC` WAL frame to `shard_id`'s active segment,
    /// rolling automatically at `max_wal_seg_extents` or `max_wal_seg_bytes`.
    ///
    /// Serializes appends per shard and rolls forward on any append failure so
    /// subsequent frames never mix onto a potentially torn segment.
    pub fn wal_append_batch(&self, shard_id: u64, frame: &[u8]) -> Result<u64, DbStorageError> {
        if frame.len() > MAX_BATCH_BYTES {
            return Err(DbStorageError::InvalidArgument(format!(
                "WAL frame length {} exceeds maximum {MAX_BATCH_BYTES}",
                frame.len()
            )));
        }
        let len_u32 = u32::try_from(frame.len()).map_err(|_| {
            DbStorageError::InvalidArgument("WAL frame length exceeds u32::MAX".to_string())
        })?;
        let mut record = Vec::with_capacity(WAL_RECORD_HEADER_LEN + frame.len());
        record.extend_from_slice(&len_u32.to_le_bytes());
        record.extend_from_slice(frame);
        let rec_len = record.len() as u64;

        let shard_lock = self.shard_wal_lock(shard_id)?;
        let _guard = shard_lock
            .lock()
            .map_err(|_| DbStorageError::Io("shard WAL lock poisoned".to_string()))?;

        let existing_seg = self
            .state
            .lock()
            .map_err(|_| DbStorageError::Io("storage state lock poisoned".to_string()))?
            .active_wal
            .get(&shard_id)
            .copied();

        let cur = match existing_seg {
            Some(s) => s,
            None => {
                let existing = self.wal_list_segments(shard_id)?;
                let existing_max = existing.last().map(|s| s.seg_seq).unwrap_or(0);
                let ptr_key = shard_manifest_ptr_key(&self.tenant_id, shard_id);
                let flushed_wal_seg = match self.backend.kv_get(&ptr_key)? {
                    Some(raw) => ShardManifestPtr::decode(&raw)?.flushed_wal_seg,
                    None => 0,
                };
                let initial = ActiveWalSeg {
                    seg_seq: existing_max.max(flushed_wal_seg).saturating_add(1),
                    extents: 0,
                    bytes: 0,
                };
                let mut st = self
                    .state
                    .lock()
                    .map_err(|_| DbStorageError::Io("storage state lock poisoned".to_string()))?;
                st.active_wal.insert(shard_id, initial);
                initial
            }
        };

        let need_roll = cur.extents > 0
            && (cur.extents >= self.max_wal_seg_extents
                || cur.bytes.saturating_add(rec_len) > self.max_wal_seg_bytes);
        let next = if need_roll {
            ActiveWalSeg {
                seg_seq: cur.seg_seq.saturating_add(1),
                extents: 0,
                bytes: 0,
            }
        } else {
            cur
        };
        {
            let mut st = self
                .state
                .lock()
                .map_err(|_| DbStorageError::Io("storage state lock poisoned".to_string()))?;
            st.active_wal.insert(shard_id, next);
        }
        let seg_seq = next.seg_seq;

        let wal_dir = shard_wal_dir(&self.tenant_id, shard_id);
        self.backend.mkdir_p(&wal_dir)?;
        let path = shard_wal_path(&self.tenant_id, shard_id, seg_seq);
        if let Err(err) = self.backend.append_file(&path, &record) {
            // Roll forward so subsequent appends never mix onto a potentially torn segment.
            let mut st = self
                .state
                .lock()
                .map_err(|_| DbStorageError::Io("storage state lock poisoned".to_string()))?;
            let cur_seq = st.active_wal.get(&shard_id).map(|s| s.seg_seq).unwrap_or(0);
            if cur_seq <= seg_seq {
                st.active_wal.insert(
                    shard_id,
                    ActiveWalSeg {
                        seg_seq: seg_seq.saturating_add(1),
                        extents: 0,
                        bytes: 0,
                    },
                );
            }
            return Err(err);
        }

        let mut st = self
            .state
            .lock()
            .map_err(|_| DbStorageError::Io("storage state lock poisoned".to_string()))?;
        if let Some(seg) = st.active_wal.get_mut(&shard_id) {
            if seg.seg_seq == seg_seq {
                seg.extents = seg.extents.saturating_add(1);
                seg.bytes = seg.bytes.saturating_add(rec_len);
            }
        }
        Ok(seg_seq)
    }

    /// List WAL segments for `shard_id` sorted strictly in ascending `seg_seq` order.
    pub fn wal_list_segments(&self, shard_id: u64) -> Result<Vec<WalSegmentInfo>, DbStorageError> {
        let dir = shard_wal_dir(&self.tenant_id, shard_id);
        let names = match self.backend.readdir_names(&dir) {
            Ok(n) => n,
            Err(DbStorageError::NotFound(_)) => return Ok(Vec::new()),
            Err(e) => return Err(e),
        };
        let mut segs = Vec::new();
        for name in names {
            if let Some(hex) = name.strip_suffix(".wal") {
                if let Ok(seg_seq) = u64::from_str_radix(hex, 16) {
                    segs.push(WalSegmentInfo {
                        seg_seq,
                        path: format!("{dir}/{name}"),
                    });
                }
            }
        }
        segs.sort_by_key(|s| s.seg_seq);
        Ok(segs)
    }

    /// Replay all WAL segments with `seg_seq >= flushed_wal_seg` in ascending
    /// order, skipping frames with `tx_seq <= flushed_tx_seq`.
    ///
    /// Tolerates a truncated/corrupt tail only on the very end of the highest
    /// segment; fails closed on mid-log corruption or corruption in any earlier
    /// segment.
    pub fn wal_replay_into_engine(
        &self,
        shard_id: u64,
        engine: &mut LsmEngine,
        flushed_wal_seg: u64,
        flushed_tx_seq: u64,
    ) -> Result<WalReplayReport, DbStorageError> {
        let segs: Vec<WalSegmentInfo> = self
            .wal_list_segments(shard_id)?
            .into_iter()
            .filter(|s| s.seg_seq >= flushed_wal_seg)
            .collect();
        let mut report = WalReplayReport {
            highest_seg_seq: flushed_wal_seg,
            last_tx_seq: flushed_tx_seq,
            ..Default::default()
        };
        let mut cf_bytes = BTreeMap::new();
        let mut cleared = BTreeMap::new();

        for (seg_idx, seg) in segs.iter().enumerate() {
            let is_highest = seg_idx + 1 == segs.len();
            let raw = self.backend.read_file(&seg.path)?;
            let mut frames: Vec<&[u8]> = Vec::new();
            let mut off = 0usize;
            let mut truncated_tail = false;

            while off < raw.len() {
                if off + WAL_RECORD_HEADER_LEN > raw.len() {
                    if is_highest {
                        truncated_tail = true;
                        break;
                    }
                    return Err(DbStorageError::Corrupt(format!(
                        "truncated WAL header in non-final segment {} ({})",
                        seg.seg_seq, seg.path
                    )));
                }
                let frame_len =
                    u32::from_le_bytes([raw[off], raw[off + 1], raw[off + 2], raw[off + 3]])
                        as usize;
                if frame_len == 0 || frame_len > MAX_BATCH_BYTES {
                    return Err(DbStorageError::Corrupt(format!(
                        "invalid WAL frame length {frame_len} in segment {}",
                        seg.seg_seq
                    )));
                }
                let start = off + WAL_RECORD_HEADER_LEN;
                let end = start.checked_add(frame_len).ok_or_else(|| {
                    DbStorageError::Corrupt("WAL frame offset overflow".to_string())
                })?;
                if end > raw.len() {
                    if is_highest {
                        truncated_tail = true;
                        break;
                    }
                    return Err(DbStorageError::Corrupt(format!(
                        "truncated WAL payload in non-final segment {} ({})",
                        seg.seg_seq, seg.path
                    )));
                }
                let slice = &raw[start..end];
                let is_final_frame = end == raw.len();
                if let Err(err) = decode_batch_ref(slice) {
                    if is_highest && is_final_frame {
                        truncated_tail = true;
                        break;
                    }
                    return Err(DbStorageError::Corrupt(format!(
                        "mid-log WAL corruption in segment {}: {err}",
                        seg.seg_seq
                    )));
                }
                frames.push(slice);
                off = end;
            }

            if !frames.is_empty() {
                let (summary, _) = replay_frames_into_lsm_state(
                    engine,
                    &frames,
                    flushed_tx_seq,
                    false,
                    &mut cf_bytes,
                    &mut cleared,
                )
                .map_err(|e| DbStorageError::Corrupt(e.to_string()))?;
                report.frames_replayed += summary.frames_replayed;
                report.frames_skipped += summary.frames_skipped_checkpoint;
                report.ops_applied += summary.ops_applied;
                if summary.last_tx_seq > report.last_tx_seq {
                    report.last_tx_seq = summary.last_tx_seq;
                }
            }
            if truncated_tail {
                report.truncated_tail_ignored = true;
            }
            report.segments_replayed += 1;
            report.highest_seg_seq = report.highest_seg_seq.max(seg.seg_seq);
        }

        Ok(report)
    }

    /// Unlink and GC all WAL segments with `seg_seq < flushed_wal_seg`.
    ///
    /// Keeps `seg_seq == flushed_wal_seg` because it may still contain
    /// unflushed frames with `tx_seq > flushed_tx_seq`.
    pub fn trim_obsolete_wal_segments(
        &self,
        shard_id: u64,
        flushed_wal_seg: u64,
    ) -> Result<WalTrimReport, DbStorageError> {
        let segs = self.wal_list_segments(shard_id)?;
        let mut report = WalTrimReport::default();
        for seg in segs {
            if seg.seg_seq < flushed_wal_seg {
                match self.backend.unlink_and_gc(&seg.path) {
                    Ok(()) | Err(DbStorageError::NotFound(_)) => {
                        report.trimmed_segments.push(seg.seg_seq);
                    }
                    Err(e) => {
                        report.failed_segments.push((seg.seg_seq, e.to_string()));
                    }
                }
            }
        }
        Ok(report)
    }
}
