//! Offline consistency verification (`fsck`) for SegmentStore (SB v6).

use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io;
use std::path::Path;
use std::sync::Arc;

use crate::device::{align_up, BlockDevice, DeviceConfig, IoMode};
use crate::meta::redb_store::DEFAULT_CACHE_SIZE;
use crate::meta::{MetaStore, RedbMetaStore, RegionBackend, SEGMENT_STATE_FREE};

use super::format::{crc32, parse_superblock, ALIGN, SB_BLOCK};
use super::SegmentStore;

/// Verification outcome of `SegmentStore::fsck`.
#[derive(Debug, Default, Clone)]
pub struct FsckReport {
    /// Which superblock slot carried the open: "A", "B",
    /// "repaired-A", "repaired-B", or "both-bad".
    pub superblock: String,
    pub segments_scanned: u64,
    pub records_ok: u64,
    pub records_corrupt: u64,
    pub commits_ok: u64,
    pub commits_corrupt: u64,
    /// Valid records never covered by a commit block (always 0 in SB v6).
    pub orphans: u64,
    /// Live index entries stored in `RedbMetaStore`.
    pub index_entries: u64,
    /// Recovery scan counters (populated from `RedbMetaStore` metadata).
    pub recover_applied: u64,
    pub recover_orphans: u64,
    pub recover_ms: u64,
    /// Overlapping live records or live-byte accounting disagreement.
    pub live_bytes_mismatch: bool,
    pub problems: Vec<String>,
}

impl SegmentStore {
    /// Verify the SB v6 image at `path`:
    /// 1. Check superblock slots A/B (rewriting the bad slot when `repair=true`).
    /// 2. Open `RedbMetaStore` read-only with full page-checksum integrity check.
    /// 3. Walk every segment via `meta.scan_segment(seg, 0, usize::MAX)`:
    ///    - verify payload bounds and 4 KiB alignment,
    ///    - verify payload CRC on disk,
    ///    - verify no overlapping live extents,
    ///    - verify `SEGMENTS.live_bytes` / `SEGMENTS.live_count` match `CHUNKS`.
    pub fn fsck(path: &Path, mode: IoMode, repair: bool) -> io::Result<FsckReport> {
        let t0 = std::time::Instant::now();
        let mut report = FsckReport::default();

        let probe_cfg = DeviceConfig {
            path: path.to_path_buf(),
            mode,
            read_only: !repair,
            create_bytes: None,
            nsid: 1,
            flush_policy: crate::device::FlushPolicy::Fsync,
        };
        let probe = BlockDevice::open(&probe_cfg)?;
        let mut sba = [0u8; SB_BLOCK as usize];
        let mut sbb = [0u8; SB_BLOCK as usize];
        probe.read_exact_at(&mut sba, 0)?;
        probe.read_exact_at(&mut sbb, SB_BLOCK)?;
        let layout_a = parse_superblock(&sba);
        let layout_b = parse_superblock(&sbb);
        let layout = match (layout_a, layout_b) {
            (Ok(la), Ok(_)) => {
                report.superblock = "A".into();
                la
            }
            (Ok(la), Err(_)) => {
                report.superblock = "A".into();
                report.problems.push("superblock B corrupt (A ok)".into());
                if repair {
                    probe.write_all_sync(SB_BLOCK, &sba)?;
                    report.superblock = "repaired-B".into();
                }
                la
            }
            (Err(_), Ok(lb)) => {
                report.superblock = "B".into();
                report.problems.push("superblock A corrupt (B ok)".into());
                if repair {
                    probe.write_all_sync(0, &sbb)?;
                    report.superblock = "repaired-A".into();
                }
                lb
            }
            (Err(_), Err(_)) => {
                report.superblock = "both-bad".into();
                report
                    .problems
                    .push("both superblocks corrupt; image unopenable".into());
                return Ok(report);
            }
        };

        // Open RedbMetaStore read-only with full integrity verification.
        let meta_file = Arc::new(OpenOptions::new().read(true).open(path)?);
        let backend = RegionBackend::open_existing(meta_file, layout.meta_offset, layout.meta_len)?;
        let meta = match RedbMetaStore::open_read_only_with_backend_checked(backend, DEFAULT_CACHE_SIZE) {
            Ok(m) => m,
            Err(e) => {
                report
                    .problems
                    .push(format!("redb metadata integrity check failed: {e}"));
                return Ok(report);
            }
        };

        let seg_metas: HashMap<u32, crate::meta::SegmentMeta> =
            meta.load_segments()?.into_iter().collect();

        let mut payload_buf: Vec<u8> = Vec::new();
        let mut live_bytes_by_seg: HashMap<u32, u64> = HashMap::new();
        let mut live_count_by_seg: HashMap<u32, u64> = HashMap::new();
        let mut total_entries = 0u64;

        for seg in 0..layout.segment_count {
            report.segments_scanned += 1;
            let seg_u32 = seg as u32;
            let seg_meta = seg_metas.get(&seg_u32).copied().unwrap_or_default();
            let seg_base = layout.data_offset + seg * layout.segment_size;

            // Sort by (rel_offset, sub_offset, id) so packed small records in a
            // slab are checked in physical write order rather than id order.
            let mut entries = meta.scan_segment(seg_u32, 0, usize::MAX)?;
            entries.sort_by_key(|(id, cm)| (cm.rel_offset, cm.sub_offset, *id));
            if seg_meta.state == SEGMENT_STATE_FREE && !entries.is_empty() {
                report.live_bytes_mismatch = true;
                report.problems.push(format!(
                    "segment {seg} is Free but has {} entries in SEG_ENTRIES",
                    entries.len()
                ));
            }

            let mut prev_end: u64 = 0;
            for (id, cm) in &entries {
                total_entries += 1;
                if cm.segment != seg_u32 {
                    report.live_bytes_mismatch = true;
                    report.problems.push(format!(
                        "segment {seg} SEG_ENTRIES mismatch for chunk {id:?} (meta.segment={})",
                        cm.segment
                    ));
                }

                let rel = cm.rel_offset as u64;
                let sub = cm.sub_offset as u64;
                let len = cm.len as u64;
                let payload_rel = rel.saturating_add(sub);
                let payload_end = payload_rel.saturating_add(len);

                if !rel.is_multiple_of(ALIGN) || payload_end > layout.segment_size {
                    report.records_corrupt += 1;
                    report.problems.push(format!(
                        "segment {seg} offset {payload_rel}: entry out of segment bounds (len={len})"
                    ));
                    continue;
                }

                if payload_rel < prev_end {
                    report.live_bytes_mismatch = true;
                    report.problems.push(format!(
                        "overlapping live records in segment {seg} at {payload_rel} < {prev_end}"
                    ));
                }
                prev_end = prev_end.max(payload_end);

                let ok = if cm.len == 0 {
                    crc32(&[]) == cm.payload_crc
                } else {
                    let want = align_up(sub + len, ALIGN) as usize;
                    if payload_buf.len() < want {
                        payload_buf.resize(want, 0);
                    }
                    let abs = seg_base + rel;
                    match probe.read_exact_at(&mut payload_buf[..want], abs) {
                        Ok(()) => {
                            let s = sub as usize;
                            crc32(&payload_buf[s..s + cm.len as usize]) == cm.payload_crc
                        }
                        Err(_) => false,
                    }
                };
                if ok {
                    report.records_ok += 1;
                } else {
                    report.records_corrupt += 1;
                    report.problems.push(format!(
                        "segment {seg} offset {payload_rel}: payload checksum mismatch"
                    ));
                }

                *live_bytes_by_seg.entry(seg_u32).or_default() += len;
                *live_count_by_seg.entry(seg_u32).or_default() += 1;
            }

            let want_bytes = live_bytes_by_seg.get(&seg_u32).copied().unwrap_or(0);
            let want_count = live_count_by_seg.get(&seg_u32).copied().unwrap_or(0);
            if want_bytes != seg_meta.live_bytes {
                report.live_bytes_mismatch = true;
                report.problems.push(format!(
                    "segment {seg} live_bytes {} != index sum {want_bytes}",
                    seg_meta.live_bytes
                ));
            }
            if want_count != seg_meta.live_count {
                report.live_bytes_mismatch = true;
                report.problems.push(format!(
                    "segment {seg} live_count {} != index count {want_count}",
                    seg_meta.live_count
                ));
            }
        }

        report.index_entries = total_entries;
        report.recover_applied = total_entries;
        report.recover_ms = t0.elapsed().as_millis() as u64;
        Ok(report)
    }
}
