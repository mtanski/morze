//! Idle background scrub (R13): verify aligned on-disk payload extents
//! against `ChunkMeta::payload_crc` and flag corrupt entries with
//! `ENTRY_FLAG_SCRUB_BAD` (persisted via `RedbMetaStore`).

use std::io;

use crate::device::align_up;
use crate::meta::{CommitDurability, MetaOp, MetaStore};

use super::format::{crc32, ALIGN, ENTRY_FLAG_SCRUB_BAD};
use super::{seg_state_to_u8, SegState, SegmentStore};

/// Outcome of a single `SegmentStore::scrub_step` invocation.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ScrubReport {
    /// Number of committed entries whose payload CRC was checked.
    pub checked: u64,
    /// Number of entries failing payload CRC verification (marked `ENTRY_FLAG_SCRUB_BAD`).
    pub bad: u64,
    /// Number of device read errors encountered during scrubbing.
    pub errors: u64,
}

impl SegmentStore {
    /// Verify up to `max_entries` committed live entries across segments,
    /// advancing each segment's persisted `scrub_cursor` in `RedbMetaStore`.
    ///
    /// Reads aligned payload extents directly from disk and compares against
    /// `ChunkMeta::payload_crc`. On mismatch, marks the entry's flags with
    /// `ENTRY_FLAG_SCRUB_BAD`, persists `MetaOp::SetScrubBad`, and increments
    /// `metrics.crc_errors`. Entries still resident in staging or in-flight
    /// write batches are skipped until flushed.
    pub fn scrub_step(&self, max_entries: usize) -> io::Result<ScrubReport> {
        let mut report = ScrubReport::default();
        if max_entries == 0 {
            return Ok(report);
        }
        let inner = self.lock_inner_mut();
        let seg_count = inner.segments.len();
        let mut read_buf: Vec<u8> = Vec::new();
        let mut remaining = max_entries;
        let mut ops: Vec<MetaOp> = Vec::new();
        let mut seg_updates: Vec<(u32, u8, u32, u32, u32)> = Vec::new();

        for seg in 0..seg_count {
            if remaining == 0 {
                break;
            }
            if inner.segments[seg].state == SegState::Free {
                if inner.segments[seg].scrub_cursor != 0
                    || inner.segments[seg].scrub_cursor_id != [0u8; 16]
                {
                    inner.segments[seg].scrub_cursor = 0;
                    inner.segments[seg].scrub_cursor_id = [0u8; 16];
                    if !self.read_only {
                        let st = &inner.segments[seg];
                        seg_updates.push((
                            seg as u32,
                            seg_state_to_u8(st.state),
                            st.gen,
                            st.tail,
                            0,
                        ));
                    }
                }
                continue;
            }

            let seg_base = self.layout.data_offset + seg as u64 * self.layout.segment_size;
            let cursor = inner.segments[seg].scrub_cursor;
            let cursor_id = inner.segments[seg].scrub_cursor_id;

            // Fetch live entries from redb ordered by (rel_offset, id).
            // Request one extra entry to know whether we wrapped or have a next cursor.
            let mut entries =
                self.meta
                    .scan_segment_from(seg as u32, cursor, cursor_id, remaining + 1)?;
            let mut wrapped = false;
            if entries.is_empty() {
                if cursor != 0 || cursor_id != [0u8; 16] {
                    entries = self
                        .meta
                        .scan_segment_from(seg as u32, 0, [0u8; 16], remaining + 1)?;
                }
                if entries.is_empty() {
                    if cursor != 0 || cursor_id != [0u8; 16] {
                        inner.segments[seg].scrub_cursor = 0;
                        inner.segments[seg].scrub_cursor_id = [0u8; 16];
                        if !self.read_only {
                            let st = &inner.segments[seg];
                            seg_updates.push((
                                seg as u32,
                                seg_state_to_u8(st.state),
                                st.gen,
                                st.tail,
                                0,
                            ));
                        }
                    }
                    continue;
                }
            }

            let mut idx = 0usize;
            while idx < entries.len() && remaining > 0 {
                let (id, cm) = entries[idx];
                let offset = seg_base + cm.rel_offset as u64;
                // Skip entries still buffered in staging or an in-flight batch.
                if let Some(entry_ref) = inner.index.get(&id).copied() {
                    if Self::staged_range(inner, &entry_ref).is_some() {
                        idx += 1;
                        continue;
                    }
                }

                let ok = if cm.len == 0 {
                    Ok(crc32(&[]) == cm.payload_crc)
                } else {
                    let skip = cm.sub_offset as usize;
                    let want = align_up(skip as u64 + cm.len as u64, ALIGN) as usize;
                    if read_buf.len() < want {
                        read_buf.resize(want, 0);
                    }
                    self.dev()
                        .read_exact_at(&mut read_buf[..want], offset)
                        .map(|()| crc32(&read_buf[skip..skip + cm.len as usize]) == cm.payload_crc)
                };

                report.checked += 1;
                remaining -= 1;
                match ok {
                    Ok(true) => {}
                    Ok(false) => {
                        report.bad += 1;
                        inner.metrics.crc_errors += 1;
                        if let Some(e) = inner.index.get_mut(&id) {
                            e.flags |= ENTRY_FLAG_SCRUB_BAD;
                        }
                        if !self.read_only {
                            ops.push(MetaOp::SetScrubBad { id });
                        }
                    }
                    Err(_) => {
                        report.errors += 1;
                    }
                }
                idx += 1;
            }

            if idx >= entries.len() {
                wrapped = true;
            }
            let (next_cursor, next_cursor_id) = if wrapped {
                (0, [0u8; 16])
            } else {
                (entries[idx].1.rel_offset, entries[idx].0)
            };
            if next_cursor != inner.segments[seg].scrub_cursor
                || next_cursor_id != inner.segments[seg].scrub_cursor_id
            {
                let rel_changed = next_cursor != inner.segments[seg].scrub_cursor;
                inner.segments[seg].scrub_cursor = next_cursor;
                inner.segments[seg].scrub_cursor_id = next_cursor_id;
                if rel_changed && !self.read_only {
                    let st = &inner.segments[seg];
                    seg_updates.push((
                        seg as u32,
                        seg_state_to_u8(st.state),
                        st.gen,
                        st.tail,
                        next_cursor,
                    ));
                }
            }
        }

        if !self.read_only && (!ops.is_empty() || !seg_updates.is_empty()) {
            self.meta
                .commit_batch_with_tails(&ops, &seg_updates, CommitDurability::Immediate)?;
        }
        Ok(report)
    }

    /// Return whether `id` is currently flagged with `ENTRY_FLAG_SCRUB_BAD`.
    pub fn is_scrub_bad(&self, id: &[u8; 16]) -> bool {
        self.lock_inner()
            .index
            .get(id)
            .is_some_and(|e| e.flags & ENTRY_FLAG_SCRUB_BAD != 0)
    }

    /// Return the current persisted `scrub_cursor` for `segment`.
    pub fn segment_scrub_cursor(&self, segment: usize) -> Option<u32> {
        self.lock_inner()
            .segments
            .get(segment)
            .map(|s| s.scrub_cursor)
    }
}
