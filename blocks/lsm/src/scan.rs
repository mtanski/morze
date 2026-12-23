//! Sans-IO prefix scan state machine and tail-pruning merge helpers.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap};

use crate::manifest::SstMeta;
use crate::sstable::ValueEntry;
use crate::{LsmEngine, LsmScan};

pub(crate) struct ScanState {
    prefix: Vec<u8>,
    cursor: Option<Vec<u8>>,
    limit: usize,
    done_ssts: BTreeSet<u64>,
    next_block_idx: HashMap<u64, usize>,
    merged: BTreeMap<Vec<u8>, ValueEntry>,
    live_count: usize,
    cutoff: Option<Vec<u8>>,
    mem_merged: bool,
}

impl LsmEngine {
    /// Perform a sans-IO prefix scan (e.g., `readdir`) starting strictly after `cursor` in CF `0`.
    pub fn scan_prefix(&mut self, prefix: &[u8], cursor: Option<&[u8]>, limit: usize) -> LsmScan {
        if limit == 0 {
            self.scan_state = None;
            return LsmScan::Done(Vec::new());
        }

        let same_scan = self.scan_state.as_ref().is_some_and(|st| {
            st.prefix.as_slice() == prefix && st.cursor.as_deref() == cursor && st.limit == limit
        });
        if !same_scan {
            self.scan_state = Some(ScanState {
                prefix: prefix.to_vec(),
                cursor: cursor.map(|c| c.to_vec()),
                limit,
                done_ssts: BTreeSet::new(),
                next_block_idx: HashMap::new(),
                merged: BTreeMap::new(),
                live_count: 0,
                cutoff: None,
                mem_merged: false,
            });
        }

        let mut state = self.scan_state.take().expect("scan_state initialized");

        // Merge in-memory tables once at the start of the scan (newest wins).
        if !state.mem_merged {
            let start = match cursor {
                Some(c) if c > prefix => c,
                _ => prefix,
            };
            let range = (std::ops::Bound::Included(start), std::ops::Bound::Unbounded);
            for (k, v) in self.active_memtable.range::<[u8], _>(range) {
                if !k.starts_with(prefix) {
                    break;
                }
                if key_matches_scan(k, prefix, cursor)
                    && !maybe_insert_merged(
                        &mut state.merged,
                        state.limit,
                        &mut state.live_count,
                        &mut state.cutoff,
                        k,
                        v,
                    )
                {
                    break;
                }
            }
            for frozen in self.frozen_memtables.iter().rev() {
                for (k, v) in frozen.entries.range::<[u8], _>(range) {
                    if !k.starts_with(prefix) {
                        break;
                    }
                    if key_matches_scan(k, prefix, cursor)
                        && !maybe_insert_merged(
                            &mut state.merged,
                            state.limit,
                            &mut state.live_count,
                            &mut state.cutoff,
                            k,
                            v,
                        )
                    {
                        break;
                    }
                }
            }
            state.mem_merged = true;
        }

        // Collect overlapping SSTables ordered newest-to-oldest.
        let mut ssts: Vec<SstMeta> = Vec::new();
        if let Some(l0) = self.manifest.levels.first() {
            let mut l0_hits: Vec<SstMeta> = l0
                .iter()
                .filter(|m| m.overlaps_prefix(prefix))
                .cloned()
                .collect();
            l0_hits.sort_by_key(|a| Reverse(a.sst_id));
            ssts.extend(l0_hits);
        }
        for level in self.manifest.levels.iter().skip(1) {
            for meta in level {
                if meta.overlaps_prefix(prefix) {
                    ssts.push(meta.clone());
                }
            }
        }

        for meta in ssts {
            if state.done_ssts.contains(&meta.sst_id) {
                continue;
            }
            if state
                .cutoff
                .as_deref()
                .is_some_and(|c| meta.min_key.as_slice() > c)
            {
                // Skip only this SST (never break): L0 SSTs are ordered
                // newest-to-oldest and may overlap with earlier key ranges.
                state.done_ssts.insert(meta.sst_id);
                continue;
            }
            let Some(cached_meta) = self.meta_cache.get_arc(meta.sst_id) else {
                let (offset, len) = meta.meta_region();
                self.scan_state = Some(state);
                return LsmScan::NeedMeta {
                    sst_id: meta.sst_id,
                    chunk_id: meta.chunk_id_128(),
                    offset,
                    len,
                };
            };

            let block_list = cached_meta.index.find_blocks_for_prefix(prefix);
            let mut idx = state.next_block_idx.get(&meta.sst_id).copied().unwrap_or(0);
            while idx < block_list.len() {
                let entry = &block_list[idx];
                let block_off = entry.offset;
                let block_len = entry.len;
                if let Some(c) = cursor {
                    if entry.last_key.as_slice() <= c {
                        idx += 1;
                        continue;
                    }
                }
                let block_opt = if let Some(ref sc) = self.shared_block_cache {
                    sc.with_cache_mut(|c| c.get_arc((meta.chunk_id_128(), block_off)))
                } else {
                    self.block_cache.get_arc((meta.sst_id, block_off))
                };
                let Some(block) = block_opt else {
                    state.next_block_idx.insert(meta.sst_id, idx);
                    self.scan_state = Some(state);
                    return LsmScan::NeedBlock {
                        sst_id: meta.sst_id,
                        chunk_id: meta.chunk_id_128(),
                        offset: block_off,
                        len: block_len,
                    };
                };
                let mut hit_cutoff = false;
                let mut iter = block.iter();
                while let Some((k, v_opt)) = iter.next_borrowed() {
                    if !meta.is_in_bounds(k) {
                        continue;
                    }
                    if key_matches_scan(k, prefix, cursor)
                        && !maybe_insert_merged_borrowed(
                            &mut state.merged,
                            state.limit,
                            &mut state.live_count,
                            &mut state.cutoff,
                            k,
                            v_opt,
                        )
                    {
                        hit_cutoff = true;
                        break;
                    }
                }
                if hit_cutoff {
                    break;
                }
                idx += 1;
            }
            state.next_block_idx.remove(&meta.sst_id);
            state.done_ssts.insert(meta.sst_id);
        }

        let mut results = Vec::with_capacity(limit.min(state.merged.len()));
        for (k, v) in state.merged {
            if let ValueEntry::Put(val) = v {
                results.push((k, val));
                if results.len() >= limit {
                    break;
                }
            }
        }
        LsmScan::Done(results)
    }
}

#[inline]
fn key_matches_scan(key: &[u8], prefix: &[u8], cursor: Option<&[u8]>) -> bool {
    if !key.starts_with(prefix) {
        return false;
    }
    if let Some(c) = cursor {
        if key <= c {
            return false;
        }
    }
    true
}

fn maybe_insert_merged(
    merged: &mut BTreeMap<Vec<u8>, ValueEntry>,
    limit: usize,
    live_count: &mut usize,
    cutoff: &mut Option<Vec<u8>>,
    k: &[u8],
    v: &ValueEntry,
) -> bool {
    if !merged.contains_key(k) {
        if cutoff.as_deref().is_some_and(|c| k > c) {
            return false;
        }
        merged.insert(k.to_vec(), v.clone());
        if matches!(v, ValueEntry::Put(_)) {
            *live_count += 1;
            if *live_count >= limit {
                *cutoff = prune_merged_tail(merged, limit, live_count);
            }
        }
    }
    true
}

fn maybe_insert_merged_borrowed(
    merged: &mut BTreeMap<Vec<u8>, ValueEntry>,
    limit: usize,
    live_count: &mut usize,
    cutoff: &mut Option<Vec<u8>>,
    k: &[u8],
    v_opt: Option<&[u8]>,
) -> bool {
    if !merged.contains_key(k) {
        if cutoff.as_deref().is_some_and(|c| k > c) {
            return false;
        }
        let is_put = v_opt.is_some();
        let entry = match v_opt {
            Some(val) => ValueEntry::Put(val.to_vec()),
            None => ValueEntry::Tombstone,
        };
        merged.insert(k.to_vec(), entry);
        if is_put {
            *live_count += 1;
            if *live_count >= limit {
                *cutoff = prune_merged_tail(merged, limit, live_count);
            }
        }
    }
    true
}

/// Pop excess live entries and any trailing tombstones from the tail in `O(log n)` per pop.
fn prune_merged_tail(
    merged: &mut BTreeMap<Vec<u8>, ValueEntry>,
    limit: usize,
    live_count: &mut usize,
) -> Option<Vec<u8>> {
    while *live_count > limit {
        match merged.pop_last() {
            Some((_, ValueEntry::Put(_))) => {
                *live_count -= 1;
            }
            Some((_, ValueEntry::Tombstone)) => {}
            None => break,
        }
    }
    while let Some((_, ValueEntry::Tombstone)) = merged.last_key_value() {
        let _ = merged.pop_last();
    }
    if *live_count == limit {
        merged.last_key_value().map(|(k, _)| k.clone())
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use crate::{LsmConfig, LsmEngine, LsmScan};

    #[test]
    fn scan_prefix_skips_high_l0_sst_without_breaking_older_overlapping_l0() {
        let mut engine = LsmEngine::new(LsmConfig {
            num_levels: 3,
            block_size: 256,
            l0_compaction_trigger: 16,
            ..LsmConfig::default()
        });
        let mut store: HashMap<u128, Vec<u8>> = HashMap::new();

        // Older L0 SST (sst_id 1): keys p/01, p/02 (below cutoff).
        engine.put(b"p/01".to_vec(), b"v1".to_vec(), 1);
        engine.put(b"p/02".to_vec(), b"v2".to_vec(), 2);
        engine.freeze_memtable();
        let (m1, b1) = engine.build_l0_sst(1).unwrap();
        store.insert(m1.chunk_id_128(), b1);
        engine.commit_flush(m1, 2);

        // Newer L0 SST (sst_id 2): keys p/20, p/21 (entirely above cutoff p/03).
        engine.put(b"p/20".to_vec(), b"v20".to_vec(), 3);
        engine.put(b"p/21".to_vec(), b"v21".to_vec(), 4);
        engine.freeze_memtable();
        let (m2, b2) = engine.build_l0_sst(2).unwrap();
        let sst2_id = m2.sst_id;
        store.insert(m2.chunk_id_128(), b2);
        engine.commit_flush(m2, 4);

        // Active memtable fills limit=2 with p/00 and p/03 -> initial cutoff = p/03.
        engine.put(b"p/00".to_vec(), b"m0".to_vec(), 5);
        engine.put(b"p/03".to_vec(), b"m3".to_vec(), 6);

        let mut fetched_meta = Vec::new();
        let results = loop {
            match engine.scan_prefix(b"p/", None, 2) {
                LsmScan::Done(res) => break res,
                LsmScan::NeedMeta {
                    sst_id,
                    chunk_id,
                    offset,
                    len,
                } => {
                    fetched_meta.push(sst_id);
                    let data = &store[&chunk_id][offset as usize..(offset as usize + len as usize)];
                    engine.on_meta_loaded(sst_id, data).unwrap();
                }
                LsmScan::NeedBlock {
                    sst_id,
                    chunk_id,
                    offset,
                    len,
                } => {
                    let data = &store[&chunk_id][offset as usize..(offset as usize + len as usize)];
                    engine.on_block_loaded(sst_id, offset, data).unwrap();
                }
            }
        };

        assert!(
            !fetched_meta.contains(&sst2_id),
            "newer L0 SST strictly above cutoff should be skipped without loading meta"
        );
        assert_eq!(
            results,
            vec![
                (b"p/00".to_vec(), b"m0".to_vec()),
                (b"p/01".to_vec(), b"v1".to_vec()),
            ]
        );
    }
}
