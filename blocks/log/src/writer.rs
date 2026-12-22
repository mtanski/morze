//! Sans-IO single-writer append log (`LogWriter`).

use cnode::{ChunkId, PoolId};

use crate::codec::{decode_stream, encode_into};
use crate::model::{LogConfig, LogError, LogManifest, RepairHint, SegmentMeta};
use crate::traits::{LogChunkStore, LogManifestStore};

/// Maximum bytes accepted while reconciling an unsealed segment tail on open.
pub const MAX_RECONCILE_SEGMENT_BYTES: u64 = 256 * 1024 * 1024;
const MAX_PREALLOC_RECONCILE_BYTES: usize = 4 * 1024 * 1024;

/// Encoded single-segment append ready for asynchronous dispatch to `snode`.
#[derive(Clone, Debug)]
pub struct PreparedAppend {
    pub pool_id: PoolId,
    pub chunk_id: ChunkId,
    pub expected_offset: u64,
    pub frame: Vec<u8>,
    pub lsn: u64,
}

pub struct LogWriter {
    owner_id: u64,
    epoch: u64,
    cfg: LogConfig,
    manifest: LogManifest,
    next_lsn: u64,
    active_offset: u64,
    scratch: Vec<u8>,
    repair_hints: Vec<RepairHint>,
    poisoned: bool,
}

impl LogWriter {
    /// Acquire a fenced writer epoch, seal/reconcile any unsealed tail segment,
    /// open a fresh active segment, and commit the updated manifest.
    #[allow(clippy::too_many_arguments)]
    pub fn open<M: LogManifestStore + ?Sized, C: LogChunkStore + ?Sized>(
        log_name: &str,
        owner_id: u64,
        cfg: LogConfig,
        ttl_ms: u64,
        now_ms: u64,
        manifest_store: &mut M,
        chunk_store: &mut C,
    ) -> Result<Self, LogError> {
        if log_name.is_empty() {
            return Err(LogError::InvalidArg("log_name must not be empty".to_owned()));
        }
        if cfg.max_segment_bytes == 0 {
            return Err(LogError::InvalidArg(
                "max_segment_bytes must be > 0".to_owned(),
            ));
        }
        if cfg.max_rpc_bytes == 0 {
            return Err(LogError::InvalidArg("max_rpc_bytes must be > 0".to_owned()));
        }

        let epoch = manifest_store.acquire_epoch(log_name, owner_id, ttl_ms, now_ms)?;
        let mut manifest = match manifest_store.load_manifest(log_name)? {
            Some(m) => m,
            None => LogManifest {
                log_name: log_name.to_owned(),
                epoch,
                next_seg_id: 0,
                trimmed_lsn: 0,
                segments: Vec::new(),
            },
        };
        manifest.epoch = epoch;

        let mut next_lsn = manifest.trimmed_lsn;

        let seg_count = manifest.segments.len();
        for (idx, seg) in manifest.segments.iter_mut().enumerate() {
            let is_last = idx + 1 == seg_count;
            let must_exist = seg.byte_len > 0 || seg.end_lsn.is_some() || !is_last;
            if !seg.sealed {
                let sealed_len = match chunk_store.seal_chunk(seg.pool_id, seg.chunk_id, epoch) {
                    Ok(len) => len,
                    Err(LogError::MissingSegment { .. }) => {
                        if must_exist {
                            return Err(LogError::MissingSegment {
                                seg_id: seg.seg_id,
                                chunk_id: seg.chunk_id,
                            });
                        }
                        0
                    }
                    Err(e) => return Err(e),
                };

                if sealed_len == 0 && must_exist {
                    return Err(LogError::MissingSegment {
                        seg_id: seg.seg_id,
                        chunk_id: seg.chunk_id,
                    });
                }

                let (valid_len, last_lsn) = reconcile_segment(
                    seg.pool_id,
                    seg.chunk_id,
                    sealed_len,
                    cfg.max_rpc_bytes,
                    chunk_store,
                )?;
                seg.byte_len = valid_len;
                seg.sealed = true;
                if let Some(last) = last_lsn {
                    seg.end_lsn = Some(last);
                }
            }

            let seg_next = seg.end_lsn.map(|e| e + 1).unwrap_or(seg.start_lsn);
            if seg_next > next_lsn {
                next_lsn = seg_next;
            }
        }

        let seg_id = manifest.next_seg_id;
        manifest.next_seg_id = manifest
            .next_seg_id
            .checked_add(1)
            .ok_or_else(|| LogError::InvalidArg("next_seg_id overflow".to_owned()))?;
        let chunk_id = derive_chunk_id(owner_id, epoch, seg_id, log_name);

        manifest.segments.push(SegmentMeta {
            seg_id,
            pool_id: cfg.pool_id,
            chunk_id,
            start_lsn: next_lsn,
            end_lsn: None,
            byte_len: 0,
            sealed: false,
        });

        manifest_store.cas_manifest(epoch, &manifest)?;

        Ok(Self {
            owner_id,
            epoch,
            cfg,
            manifest,
            next_lsn,
            active_offset: 0,
            scratch: Vec::new(),
            repair_hints: Vec::new(),
            poisoned: false,
        })
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Update the writer's active fencing epoch after a lease renewal.
    pub fn set_epoch(&mut self, epoch: u64) {
        self.epoch = epoch;
        self.manifest.epoch = epoch;
    }

    pub fn next_lsn(&self) -> u64 {
        self.next_lsn
    }

    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    pub fn manifest(&self) -> &LogManifest {
        &self.manifest
    }

    /// Encode a single payload for non-blocking append on the current active
    /// segment without modifying writer state. Returns `None` if the writer is
    /// poisoned, the active segment is sealed, or the frame exceeds
    /// `max_rpc_bytes` or would trigger segment rollover.
    pub fn try_prepare_append(&self, payload: &[u8]) -> Option<PreparedAppend> {
        if self.poisoned {
            return None;
        }
        let active_idx = self.active_segment_index().ok()?;
        let seg = &self.manifest.segments[active_idx];
        if seg.sealed {
            return None;
        }
        let lsn = self.next_lsn;
        let frame_len = payload.len().checked_add(crate::codec::HEADER_LEN)?;
        if frame_len > self.cfg.max_rpc_bytes {
            return None;
        }
        let mut frame = Vec::with_capacity(frame_len);
        encode_into(&mut frame, self.epoch, lsn, payload).ok()?;
        if frame.len() > self.cfg.max_rpc_bytes {
            return None;
        }
        if self.active_offset.saturating_add(frame.len() as u64) >= self.cfg.max_segment_bytes {
            return None;
        }
        Some(PreparedAppend {
            pool_id: seg.pool_id,
            chunk_id: seg.chunk_id,
            expected_offset: self.active_offset,
            frame,
            lsn,
        })
    }

    /// Validate and commit a previously prepared append after `snode` acknowledges `new_len`.
    pub fn commit_prepared_append(
        &mut self,
        prepared: &PreparedAppend,
        new_len: u64,
    ) -> Result<(), LogError> {
        self.commit_prepared_batch(prepared, 1, new_len)
    }

    /// Commit a previously prepared multi-record group-commit append once the
    /// underlying chunk store acknowledges `new_len` bytes.
    pub fn commit_prepared_batch(
        &mut self,
        prepared: &PreparedAppend,
        record_count: u64,
        new_len: u64,
    ) -> Result<(), LogError> {
        if self.poisoned {
            return Err(LogError::Io(
                "log writer is poisoned and cannot commit prepared append".to_owned(),
            ));
        }
        if record_count == 0 {
            self.poisoned = true;
            return Err(LogError::InvalidArg(
                "prepared append batch must contain at least one record".to_owned(),
            ));
        }
        let active_idx = self.active_segment_index()?;
        let seg = &self.manifest.segments[active_idx];
        if seg.sealed {
            return Err(LogError::Sealed);
        }
        if (prepared.pool_id, prepared.chunk_id) != (seg.pool_id, seg.chunk_id) {
            self.poisoned = true;
            return Err(LogError::InvalidArg(
                "prepared append targets a different segment".to_owned(),
            ));
        }
        if prepared.expected_offset != self.active_offset {
            self.poisoned = true;
            return Err(LogError::OffsetMismatch {
                expected: self.active_offset,
                actual: prepared.expected_offset,
            });
        }
        let expected_last_lsn = self.next_lsn.saturating_add(record_count - 1);
        if prepared.lsn != expected_last_lsn {
            self.poisoned = true;
            return Err(LogError::InvalidArg(format!(
                "prepared append lsn {} does not match expected last lsn {}",
                prepared.lsn, expected_last_lsn
            )));
        }
        let expected_new_len = prepared
            .expected_offset
            .checked_add(prepared.frame.len() as u64)
            .ok_or_else(|| {
                self.poisoned = true;
                LogError::Corrupt("prepared append offset overflow".to_owned())
            })?;
        if new_len != expected_new_len {
            self.poisoned = true;
            return Err(LogError::OffsetMismatch {
                expected: expected_new_len,
                actual: new_len,
            });
        }

        self.active_offset = new_len;
        self.manifest.segments[active_idx].byte_len = new_len;
        self.manifest.segments[active_idx].end_lsn = Some(prepared.lsn);
        self.next_lsn = prepared.lsn + 1;
        Ok(())
    }

    /// Append a single payload, returning its assigned LSN.
    pub fn append<M: LogManifestStore + ?Sized, C: LogChunkStore + ?Sized>(
        &mut self,
        payload: &[u8],
        manifest_store: &mut M,
        chunk_store: &mut C,
    ) -> Result<u64, LogError> {
        let (first, _) = self.append_batch(&[payload], manifest_store, chunk_store)?;
        Ok(first)
    }

    /// Append a batch of payloads as consecutive LSNs, returning `(first_lsn, last_lsn)`.
    ///
    /// Performs zero manifest RPCs on the steady-state hot path. Pre-rolls to a
    /// fresh segment when the incoming batch would push a non-empty segment past
    /// `max_segment_bytes`, and post-rolls after a degraded write (`W < N`) or
    /// when `active_offset >= max_segment_bytes`.
    pub fn append_batch<M: LogManifestStore + ?Sized, C: LogChunkStore + ?Sized>(
        &mut self,
        payloads: &[&[u8]],
        manifest_store: &mut M,
        chunk_store: &mut C,
    ) -> Result<(u64, u64), LogError> {
        if self.poisoned {
            return Err(LogError::Io(
                "log writer is poisoned after a mid-batch or rollover failure".to_owned(),
            ));
        }
        if payloads.is_empty() {
            return Err(LogError::InvalidArg(
                "append_batch requires at least one payload".to_owned(),
            ));
        }

        let first_lsn = self.next_lsn;
        self.scratch.clear();
        for (idx, payload) in payloads.iter().enumerate() {
            let lsn = first_lsn + idx as u64;
            encode_into(&mut self.scratch, self.epoch, lsn, payload)?;
        }
        let last_lsn = first_lsn + (payloads.len() as u64) - 1;

        if self.active_offset > 0
            && self.active_offset.saturating_add(self.scratch.len() as u64)
                > self.cfg.max_segment_bytes
        {
            self.roll_segment(None, manifest_store, chunk_store)?;
        }

        let active_idx = self.active_segment_index()?;
        let pool_id = self.manifest.segments[active_idx].pool_id;
        let chunk_id = self.manifest.segments[active_idx].chunk_id;

        let mut degraded = false;
        let mut sent = 0usize;
        while sent < self.scratch.len() {
            let end = (sent + self.cfg.max_rpc_bytes).min(self.scratch.len());
            let outcome = match chunk_store.append_chunk(
                pool_id,
                chunk_id,
                self.active_offset,
                &self.scratch[sent..end],
            ) {
                Ok(outcome) => outcome,
                Err(err) => {
                    self.poisoned = true;
                    return Err(err);
                }
            };
            self.active_offset = outcome.new_len;
            degraded |= outcome.degraded;
            sent = end;
        }

        self.manifest.segments[active_idx].byte_len = self.active_offset;
        self.manifest.segments[active_idx].end_lsn = Some(last_lsn);
        self.next_lsn = last_lsn + 1;

        if degraded || self.active_offset >= self.cfg.max_segment_bytes {
            let reason = if degraded {
                Some("degraded append quorum".to_owned())
            } else {
                None
            };
            self.roll_segment(reason, manifest_store, chunk_store)?;
        }

        Ok((first_lsn, last_lsn))
    }

    /// Drop sealed segments strictly before `lsn` (`end_lsn < lsn`).
    ///
    /// Durability invariant: commits `cas_manifest` FIRST, and only deletes
    /// underlying chunks after the manifest CAS succeeds.
    pub fn trim_before<M: LogManifestStore + ?Sized, C: LogChunkStore + ?Sized>(
        &mut self,
        lsn: u64,
        manifest_store: &mut M,
        chunk_store: &mut C,
    ) -> Result<usize, LogError> {
        let mut candidate = self.manifest.clone();
        let mut removed = Vec::new();
        let mut kept = Vec::with_capacity(candidate.segments.len());

        for seg in candidate.segments {
            if seg.sealed
                && (seg.end_lsn.is_some_and(|e| e < lsn)
                    || (seg.end_lsn.is_none() && seg.start_lsn <= lsn))
            {
                removed.push(seg);
            } else {
                kept.push(seg);
            }
        }

        if removed.is_empty() {
            return Ok(0);
        }

        candidate.segments = kept;
        if lsn > candidate.trimmed_lsn {
            candidate.trimmed_lsn = lsn;
        }

        // Manifest-first durability: never delete chunks if CAS fails.
        manifest_store.cas_manifest(self.epoch, &candidate)?;
        self.manifest = candidate;

        for seg in &removed {
            chunk_store.delete_chunk(seg.pool_id, seg.chunk_id)?;
        }

        Ok(removed.len())
    }

    /// Drain repair hints emitted during degraded rollovers.
    pub fn drain_repair_hints(&mut self) -> Vec<RepairHint> {
        std::mem::take(&mut self.repair_hints)
    }

    /// Seal the active segment (if non-empty) and allocate/commit a fresh segment.
    ///
    /// Call before changing writer protection level (e.g. `W=2 -> W=3`) so all
    /// replicas start at offset 0 on the new segment.
    pub fn seal_and_roll<M: LogManifestStore + ?Sized, C: LogChunkStore + ?Sized>(
        &mut self,
        manifest_store: &mut M,
        chunk_store: &mut C,
    ) -> Result<(), LogError> {
        let active_idx = self.active_segment_index()?;
        let seg = &self.manifest.segments[active_idx];
        if !seg.sealed && self.active_offset == 0 && seg.byte_len == 0 {
            return Ok(());
        }
        self.roll_segment(None, manifest_store, chunk_store)
    }

    /// Seal the active segment, commit the manifest, and return the final manifest.
    pub fn close<M: LogManifestStore + ?Sized, C: LogChunkStore + ?Sized>(
        mut self,
        manifest_store: &mut M,
        chunk_store: &mut C,
    ) -> Result<LogManifest, LogError> {
        let active_idx = self.active_segment_index()?;
        let seg = &mut self.manifest.segments[active_idx];
        if !seg.sealed {
            let sealed_len = chunk_store.seal_chunk(seg.pool_id, seg.chunk_id, self.epoch)?;
            seg.byte_len = sealed_len;
            seg.sealed = true;
        }
        manifest_store.cas_manifest(self.epoch, &self.manifest)?;
        Ok(self.manifest)
    }

    fn active_segment_index(&self) -> Result<usize, LogError> {
        self.manifest
            .segments
            .len()
            .checked_sub(1)
            .ok_or_else(|| LogError::Corrupt("manifest has no active segment".to_owned()))
    }

    fn roll_segment<M: LogManifestStore + ?Sized, C: LogChunkStore + ?Sized>(
        &mut self,
        degraded_reason: Option<String>,
        manifest_store: &mut M,
        chunk_store: &mut C,
    ) -> Result<(), LogError> {
        let active_idx = self.active_segment_index()?;
        let pool_id = self.manifest.segments[active_idx].pool_id;
        let chunk_id = self.manifest.segments[active_idx].chunk_id;

        if !self.manifest.segments[active_idx].sealed {
            let sealed_len = chunk_store.seal_chunk(pool_id, chunk_id, self.epoch)?;
            self.manifest.segments[active_idx].byte_len = sealed_len;
            self.manifest.segments[active_idx].sealed = true;
        }

        let mut candidate = self.manifest.clone();
        let new_seg_id = candidate.next_seg_id;
        candidate.next_seg_id = candidate
            .next_seg_id
            .checked_add(1)
            .ok_or_else(|| LogError::InvalidArg("next_seg_id overflow".to_owned()))?;
        let new_chunk_id = derive_chunk_id(
            self.owner_id,
            self.epoch,
            new_seg_id,
            &candidate.log_name,
        );

        candidate.segments.push(SegmentMeta {
            seg_id: new_seg_id,
            pool_id: self.cfg.pool_id,
            chunk_id: new_chunk_id,
            start_lsn: self.next_lsn,
            end_lsn: None,
            byte_len: 0,
            sealed: false,
        });

        if let Err(err) = manifest_store.cas_manifest(self.epoch, &candidate) {
            self.poisoned = true;
            return Err(err);
        }
        self.manifest = candidate;
        self.active_offset = 0;
        self.poisoned = false;

        if let Some(reason) = degraded_reason {
            self.repair_hints.push(RepairHint {
                pool_id,
                chunk_id,
                reason,
            });
        }
        Ok(())
    }
}

fn reconcile_segment<C: LogChunkStore + ?Sized>(
    pool_id: PoolId,
    chunk_id: ChunkId,
    sealed_len: u64,
    max_rpc_bytes: usize,
    chunk_store: &C,
) -> Result<(u64, Option<u64>), LogError> {
    if sealed_len == 0 {
        return Ok((0, None));
    }
    if sealed_len > MAX_RECONCILE_SEGMENT_BYTES {
        return Err(LogError::Corrupt(format!(
            "segment byte length {sealed_len} exceeds reconcile cap {MAX_RECONCILE_SEGMENT_BYTES}"
        )));
    }

    let prealloc = usize::try_from(sealed_len)
        .unwrap_or(MAX_PREALLOC_RECONCILE_BYTES)
        .min(MAX_PREALLOC_RECONCILE_BYTES);
    let mut data = Vec::with_capacity(prealloc);
    let mut offset = 0u64;
    while offset < sealed_len {
        let remaining = (sealed_len - offset).min(max_rpc_bytes as u64) as usize;
        let part = chunk_store.get_range(pool_id, chunk_id, offset, remaining)?;
        if part.is_empty() {
            break;
        }
        let next_total = (data.len() as u64).saturating_add(part.len() as u64);
        if next_total > MAX_RECONCILE_SEGMENT_BYTES {
            return Err(LogError::Corrupt(format!(
                "reconcile read exceeded cap {MAX_RECONCILE_SEGMENT_BYTES} bytes"
            )));
        }
        offset += part.len() as u64;
        data.extend_from_slice(&part);
    }

    let (records, valid_len) = decode_stream(&data);
    let last_lsn = records.last().map(|r| r.lsn);
    Ok((valid_len as u64, last_lsn))
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Deterministic unique `ChunkId` derived from `(owner_id, epoch, seg_id, hash(log_name))`.
pub fn derive_chunk_id(owner_id: u64, epoch: u64, seg_id: u64, log_name: &str) -> ChunkId {
    let name_hash = fnv1a_64(log_name.as_bytes());
    let hi = splitmix64(name_hash ^ owner_id.rotate_left(17) ^ epoch.rotate_left(33));
    let lo = splitmix64(seg_id ^ epoch.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ name_hash.rotate_left(7));
    ((hi as u128) << 64) | (lo as u128)
}
