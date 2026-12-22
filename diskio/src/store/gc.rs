//! Delete and crash-safe Segment Compaction / GC (SB v6, backed by `RedbMetaStore`).

use std::io;

use crate::device::{align_up, FlushPolicy};
use crate::meta::{ChunkMeta, CommitDurability, MetaOp, MetaStore, SEGMENT_STATE_FREE};

use super::format::{crc32, ALIGN};
use super::{
    full, invalid, seg_state_to_u8, BodyRef, IndexEntry, SegState, SegmentStore, StoreInner,
    MAX_WRITE_BATCHES,
};

/// Outcome of a single `SegmentStore::gc_step` invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GcStepResult {
    /// No eligible sealed segment needed recycling or compaction.
    Idle,
    /// An empty sealed segment (`live_count == 0`) was recycled immediately.
    Recycled { segment: usize, new_gen: u32 },
    /// A sealed victim segment was compacted (live entries copied forward) and recycled.
    Compacted {
        segment: usize,
        new_gen: u32,
        moved_entries: u64,
        moved_bytes: u64,
    },
}

/// Garbage-collection configuration and cumulative counters.
#[derive(Debug, Clone)]
pub struct GcState {
    /// Minimum free segments to keep in reserve (`max(2, segment_count / 10)`).
    pub min_free_segments: usize,
    /// Utilization threshold for normal GC (default 0.70).
    pub normal_threshold: f64,
    /// Utilization threshold when free segments drop below `min_free_segments` (default 0.90).
    pub urgent_threshold: f64,
    pub compacted_segments: u64,
    pub recycled_segments: u64,
    pub moved_entries: u64,
    pub moved_bytes: u64,
}

impl GcState {
    pub fn new(segment_count: usize) -> Self {
        Self {
            min_free_segments: (segment_count / 10).max(2),
            normal_threshold: 0.70,
            urgent_threshold: 0.90,
            compacted_segments: 0,
            recycled_segments: 0,
            moved_entries: 0,
            moved_bytes: 0,
        }
    }
}

impl SegmentStore {
    /// Delete `id`: remove it from `inner.index`, decrement the segment's
    /// `live_bytes`/`live_count`, and commit `MetaOp::Delete` (immediately under
    /// `Fsync`/`Durable`, deferred under `Plp`, or queued under `Delayed`).
    ///
    /// Returns `Ok(true)` if `id` existed and was deleted, `Ok(false)` if absent.
    pub fn delete(&self, id: &[u8; 16]) -> io::Result<bool> {
        if self.read_only {
            return Err(invalid("delete on read-only image"));
        }
        let inner = self.lock_inner_mut();
        if let Some(ref e) = inner.meta_failed {
            return Err(super::clone_io_error(e));
        }
        let Some(old) = inner.index.get(id).copied() else {
            return Ok(false);
        };

        let op = MetaOp::Delete { id: *id };
        let policy = self.dev().flush_policy();
        match policy {
            FlushPolicy::Delayed => {
                inner.pending_meta_ops.push_back(op);
            }
            FlushPolicy::Fsync | FlushPolicy::Durable { .. } => {
                if let Err(e) = self.meta.commit_batch(&[op], CommitDurability::Immediate) {
                    super::mark_meta_failed(inner, super::policy_name(policy), &e);
                    return Err(e);
                }
            }
            FlushPolicy::Plp => {
                if let Err(e) = self.meta.commit_batch(&[op], CommitDurability::Deferred) {
                    super::mark_meta_failed(inner, super::policy_name(policy), &e);
                    return Err(e);
                }
            }
        }
        // R9: Purge any staged or in-flight Put entries for this id so a later
        // batch completion cannot commit Delete-then-Put and resurrect it.
        inner.staging.entries.retain(|e| &e.id != id);
        for batch in inner.writes.iter_mut() {
            batch.meta_entries.retain(|e| &e.id != id);
        }
        inner.index.remove(id);
        let oseg = old.segment as usize;
        inner.segments[oseg].live_bytes = inner.segments[oseg].live_bytes.saturating_sub(old.len as u64);
        inner.segments[oseg].live_count = inner.segments[oseg].live_count.saturating_sub(1);
        inner.seq += 1;
        Ok(true)
    }

    /// Perform one GC step using cost-benefit victim selection on `Sealed` segments.
    ///
    /// - Empty `Sealed` segments (`live_count == 0`) are recycled immediately.
    /// - Otherwise, the highest-scoring `Sealed` segment with utilization below
    ///   `gc.normal_threshold` (or `gc.urgent_threshold` when free segments are
    ///   below `gc.min_free_segments`) is compacted and recycled.
    pub fn gc_step(&self, gc: &mut GcState) -> io::Result<GcStepResult> {
        if self.read_only {
            return Err(invalid("gc on read-only image"));
        }
        if self.dev().attached() {
            return Err(invalid("gc unavailable while lane attached"));
        }
        let victim = {
            let inner = self.lock_inner();
            let free_count = inner
                .segments
                .iter()
                .filter(|s| s.state == SegState::Free)
                .count();
            let urgent = free_count < gc.min_free_segments;
            let threshold = if urgent {
                gc.urgent_threshold
            } else {
                gc.normal_threshold
            };
            if let Some(empty) = inner
                .segments
                .iter()
                .position(|s| s.state == SegState::Sealed && s.live_count == 0 && !s.unflipped_gc)
            {
                Some((empty, true))
            } else {
                let seg_size = self.layout.segment_size as f64;
                let max_seq = inner.seq.max(1) as f64;
                let mut oldest_seq: Vec<u64> = vec![u64::MAX; inner.segments.len()];
                for e in inner.index.values() {
                    let s = e.segment as usize;
                    if inner.segments[s].state == SegState::Sealed && e.seq < oldest_seq[s] {
                        oldest_seq[s] = e.seq;
                    }
                }
                let mut best: Option<(usize, f64)> = None;
                for (i, st) in inner.segments.iter().enumerate() {
                    if st.state != SegState::Sealed || st.unflipped_gc {
                        continue;
                    }
                    let util = (st.live_bytes as f64 / seg_size).clamp(0.0, 1.0);
                    if util >= threshold {
                        continue;
                    }
                    let age = if oldest_seq[i] < u64::MAX {
                        ((max_seq - oldest_seq[i] as f64) / max_seq).clamp(0.0, 1.0)
                    } else {
                        1.0
                    };
                    let score = ((1.0 - util) / (1.0 + util)) * (1.0 + age);
                    if best.is_none_or(|(_, bs)| score > bs) {
                        best = Some((i, score));
                    }
                }
                best.map(|(idx, _)| (idx, false))
            }
        };

        let Some((seg, is_empty)) = victim else {
            return Ok(GcStepResult::Idle);
        };
        if is_empty {
            self.sync_all()?;
            let inner = self.lock_inner_mut();
            let new_gen = self.recycle_segment_inner(inner, seg)?;
            gc.recycled_segments += 1;
            return Ok(GcStepResult::Recycled {
                segment: seg,
                new_gen,
            });
        }
        let (moved_entries, moved_bytes, new_gen) = self.compact_segment(seg)?;
        if moved_entries == 0 && moved_bytes == 0 {
            gc.recycled_segments += 1;
            return Ok(GcStepResult::Recycled {
                segment: seg,
                new_gen,
            });
        }
        gc.compacted_segments += 1;
        gc.recycled_segments += 1;
        gc.moved_entries += moved_entries;
        gc.moved_bytes += moved_bytes;
        Ok(GcStepResult::Compacted {
            segment: seg,
            new_gen,
            moved_entries,
            moved_bytes,
        })
    }

    /// Crash-safe copy-forward compaction of a single `Sealed` victim segment.
    ///
    /// 1. Enumerates live entries via `meta.scan_segment(victim, 0, usize::MAX)`.
    /// 2. Copies each live payload to open segment `D` (verifying payload CRC).
    /// 3. Writes and `fdatasync`s `D` on the data device **before** touching `redb`.
    /// 4. Atomically commits `[MoveIfMatches..., SetSegment(D), SetSegment(victim=Free, gen+1)]`
    ///    with `CommitDurability::Immediate`.
    /// 5. Updates `inner.index` and `inner.segments`.
    ///
    /// Returns `(moved_entries, moved_bytes, new_gen)`.
    pub fn compact_segment(&self, victim: usize) -> io::Result<(u64, u64, u32)> {
        if self.read_only {
            return Err(invalid("compact on read-only image"));
        }
        if self.dev().attached() {
            return Err(invalid("compact unavailable while lane attached"));
        }
        if victim as u64 >= self.layout.segment_count {
            return Err(invalid("victim segment out of range"));
        }

        // Flush any pending writes first so victim and redb metadata are durable & consistent.
        self.sync_all()?;

        let inner = self.lock_inner_mut();
        if inner.segments[victim].state != SegState::Sealed {
            return Err(invalid("compact victim segment is not sealed"));
        }
        if inner.open_segment == Some(victim) {
            return Err(invalid("cannot compact the currently open segment"));
        }
        if inner.segments[victim].unflipped_gc {
            return Err(invalid("cannot compact segment with unflipped gc copies"));
        }

        let live = self.meta.scan_segment(victim as u32, 0, usize::MAX)?;
        if live.is_empty() {
            let new_gen = self.recycle_segment_inner(inner, victim)?;
            return Ok((0, 0, new_gen));
        }

        if inner.open_segment.is_none() {
            self.seal_and_pick_inner(inner)?;
        }

        inner.segments[victim].unflipped_gc = true;
        inner.in_gc_flush = true;
        let mut dest_segs: Vec<usize> = Vec::new();
        let mut moved: Vec<([u8; 16], ChunkMeta, IndexEntry, u32)> = Vec::with_capacity(live.len());
        let mut read_buf: Vec<u8> = Vec::new();
        let mut moved_bytes: u64 = 0;

        let stage_res = (|| -> io::Result<()> {
            let victim_base = self.layout.data_offset + victim as u64 * self.layout.segment_size;
            for (id, old) in &live {
                let skip = old.sub_offset as usize;
                let want = align_up(skip as u64 + old.len as u64, ALIGN) as usize;
                let payload_slice = if old.len == 0 {
                    &[][..]
                } else {
                    if read_buf.len() < want {
                        read_buf.resize(want, 0);
                    }
                    let abs = victim_base + old.rel_offset as u64;
                    self.dev().read_exact_at(&mut read_buf[..want], abs)?;
                    let data = &read_buf[skip..skip + old.len as usize];
                    if crc32(data) != old.payload_crc {
                        inner.metrics.crc_errors += 1;
                        return Err(invalid("gc copy-forward payload checksum mismatch"));
                    }
                    data
                };

                if inner.writes.len() >= MAX_WRITE_BATCHES {
                    self.drive_until(inner, |i| i.writes.len() < MAX_WRITE_BATCHES)?;
                }

                let seq = inner.seq;
                let (extent_abs, sub_offset, flags, payload_crc) =
                    self.stage_record_with_gen(inner, id, old.gen, payload_slice, seq)?;
                let dest_seg = inner.staging.seg as usize;
                if dest_seg == victim {
                    return Err(full("gc destination collided with victim segment"));
                }
                if !dest_segs.contains(&dest_seg) {
                    dest_segs.push(dest_seg);
                    inner.segments[dest_seg].unflipped_gc = true;
                }
                let dest_seg_base =
                    self.layout.data_offset + dest_seg as u64 * self.layout.segment_size;
                let dest_rel = (extent_abs - dest_seg_base) as u32;
                inner.seq += 1;
                moved_bytes += old.len as u64;
                moved.push((
                    *id,
                    *old,
                    IndexEntry {
                        segment: dest_seg as u32,
                        offset: extent_abs,
                        len: old.len,
                        seq,
                        gen: old.gen,
                        payload_crc,
                        flags,
                        sub_offset,
                        shard_idx: old.shard_idx,
                        encoding: old.encoding,
                        transform: old.transform,
                    },
                    dest_rel,
                ));
            }

            // Durability barrier: flush & fdatasync destination data BEFORE
            // flipping redb metadata to point at D or freeing victim.
            self.close_batch_inner(inner)?;
            inner.sync_forced = true;
            self.try_submit_writes(inner);
            self.drive_until(inner, |i| {
                i.writes.is_empty() && i.sync_inflight.is_none() && i.unsynced_bytes == 0
            })?;
            Ok(())
        })();
        inner.in_gc_flush = false;

        if let Err(e) = stage_res {
            inner.segments[victim].unflipped_gc = false;
            for &d in &dest_segs {
                inner.segments[d].unflipped_gc = false;
            }
            return Err(e);
        }

        // Drain any in-flight reads targeting victim before recycling it.
        let v_base = self.layout.data_offset + victim as u64 * self.layout.segment_size;
        let v_end = v_base + self.layout.segment_size;
        let has_victim_reads = inner
            .pending_reads
            .iter()
            .any(|r| r.base >= v_base && r.base < v_end)
            || inner.read_tokens.iter().any(Option::is_some);
        if has_victim_reads {
            if let Err(e) = self.drive_until(inner, |i| {
                i.pending_reads.is_empty() && i.read_tokens.iter().all(Option::is_none)
            }) {
                inner.segments[victim].unflipped_gc = false;
                for &d in &dest_segs {
                    inner.segments[d].unflipped_gc = false;
                }
                return Err(e);
            }
        }

        // Atomically commit MoveIfMatches + SetSegment(D) + SetSegment(victim=Free, gen+1).
        let new_gen = inner.segments[victim].gen.wrapping_add(1);
        let mut ops: Vec<MetaOp> = Vec::with_capacity(moved.len());
        for (id, old, new_entry, dest_rel) in &moved {
            ops.push(MetaOp::MoveIfMatches {
                id: *id,
                expected_seg: victim as u32,
                expected_seq: old.seq,
                new_meta: ChunkMeta {
                    segment: new_entry.segment,
                    rel_offset: *dest_rel,
                    len: new_entry.len,
                    payload_crc: new_entry.payload_crc,
                    seq: new_entry.seq,
                    gen: new_entry.gen,
                    sub_offset: new_entry.sub_offset,
                    flags: new_entry.flags,
                    shard_idx: new_entry.shard_idx,
                    encoding: new_entry.encoding,
                    transform: new_entry.transform,
                    reserved: [0u8; 9],
                },
            });
        }
        let mut seg_updates: Vec<(u32, u8, u32, u32, u32)> = Vec::with_capacity(dest_segs.len() + 1);
        for &d in &dest_segs {
            let st = &inner.segments[d];
            seg_updates.push((d as u32, seg_state_to_u8(st.state), st.gen, st.tail, st.scrub_cursor));
        }
        seg_updates.push((victim as u32, SEGMENT_STATE_FREE, new_gen, 0, 0));

        if let Err(e) =
            self.meta
                .commit_batch_with_tails(&ops, &seg_updates, CommitDurability::Immediate)
        {
            inner.segments[victim].unflipped_gc = false;
            for &d in &dest_segs {
                inner.segments[d].unflipped_gc = false;
            }
            return Err(e);
        }

        // Flip in-memory index & segment counters to match committed redb state.
        let mut moved_entries = 0u64;
        for (id, old, new_entry, _) in moved {
            let still_matches = inner.index.get(&id).is_some_and(|cur| {
                cur.segment == old.segment && cur.seq == old.seq && cur.gen == old.gen
            });
            if still_matches {
                let oseg = old.segment as usize;
                inner.segments[oseg].live_bytes =
                    inner.segments[oseg].live_bytes.saturating_sub(old.len as u64);
                inner.segments[oseg].live_count =
                    inner.segments[oseg].live_count.saturating_sub(1);
                let dseg = new_entry.segment as usize;
                inner.segments[dseg].live_bytes += new_entry.len as u64;
                inner.segments[dseg].live_count += 1;
                inner.index.insert(id, new_entry);
                moved_entries += 1;
            }
        }
        for &d in &dest_segs {
            inner.segments[d].unflipped_gc = false;
        }

        inner.segments[victim].gen = new_gen;
        inner.segments[victim].state = SegState::Free;
        inner.segments[victim].live_bytes = 0;
        inner.segments[victim].live_count = 0;
        inner.segments[victim].tail = 0;
        inner.segments[victim].scrub_cursor = 0;
        inner.segments[victim].scrub_cursor_id = [0u8; 16];
        inner.segments[victim].unflipped_gc = false;

        Ok((moved_entries, moved_bytes, new_gen))
    }

    /// Stage a record preserving an explicit `gen` (used by GC copy-forward).
    fn stage_record_with_gen(
        &self,
        inner: &mut StoreInner,
        id: &[u8; 16],
        gen: u64,
        body: &[u8],
        seq: u64,
    ) -> io::Result<(u64, u16, u16, u32)> {
        let (extent_abs, sub_offset, flags, payload_crc) =
            self.stage_record(inner, id, BodyRef::Slice(body), seq)?;
        if let Some(last) = inner.staging.entries.last_mut() {
            last.gen = gen;
        }
        Ok((extent_abs, sub_offset, flags, payload_crc))
    }

    /// Recycle an empty sealed segment by bumping its generation and persisting
    /// `state = Free` in `RedbMetaStore`.
    fn recycle_segment_inner(&self, inner: &mut StoreInner, seg: usize) -> io::Result<u32> {
        let new_gen = inner.segments[seg].gen.wrapping_add(1);
        self.meta.commit_batch_with_tails(
            &[],
            &[(seg as u32, SEGMENT_STATE_FREE, new_gen, 0, 0)],
            CommitDurability::Immediate,
        )?;
        inner.segments[seg].gen = new_gen;
        inner.segments[seg].state = SegState::Free;
        inner.segments[seg].live_bytes = 0;
        inner.segments[seg].live_count = 0;
        inner.segments[seg].tail = 0;
        inner.segments[seg].scrub_cursor = 0;
        inner.segments[seg].scrub_cursor_id = [0u8; 16];
        inner.segments[seg].unflipped_gc = false;
        Ok(new_gen)
    }
}
