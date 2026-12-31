//! Merged overlay + `morze-lsm` cursor, point lookup, batch scan, and
//! O(1) table-clear helpers.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::ops::Bound;

use morze_lsm::{CursorEntryRef, CursorStepRef};
use turso_core::{LimboError, Result};

use super::EngineState;
use crate::async_io::{AsyncSstIo, SstReadKind};
use crate::overlay::{OverlayEntry, TxnOverlay};
use crate::store::{
    drive_cursor_batch_backward_with_scratch, drive_cursor_batch_forward_with_scratch,
    drive_get_cf, record_seen_block, record_seen_meta, step_cursor_op_async, step_get_cf_async,
    AsyncStep, SstChunkStore,
};

const COUNT_BATCH_SIZE: usize = 64;

#[inline]
fn is_masked_in_lsm_parts(
    overlay: &TxnOverlay,
    cleared_prefixes: &BTreeMap<u32, BTreeMap<Vec<u8>, BTreeSet<Vec<u8>>>>,
    cf_id: u32,
    key: &[u8],
) -> bool {
    if overlay.is_key_prefix_cleared(cf_id, key) {
        return true;
    }
    if let Some(cf_cleared) = cleared_prefixes.get(&cf_id) {
        for (prefix, live) in cf_cleared {
            if key.starts_with(prefix.as_slice()) && !live.contains(key) {
                return true;
            }
        }
    }
    false
}

#[inline]
fn should_skip_lsm_key_parts(
    overlay: &TxnOverlay,
    cleared_prefixes: &BTreeMap<u32, BTreeMap<Vec<u8>, BTreeSet<Vec<u8>>>>,
    cf_id: u32,
    key: &[u8],
) -> bool {
    overlay.get(cf_id, key).is_some()
        || is_masked_in_lsm_parts(overlay, cleared_prefixes, cf_id, key)
}

impl EngineState {
    /// Direct point lookup checking `overlay`, `cleared_prefixes`, and
    /// `LsmEngine::get_cf` directly (no `LsmCursor` creation or `SstMeta` clone).
    pub(crate) fn get_merged_exact(
        &mut self,
        cf_id: u32,
        key: &[u8],
        store: &dyn SstChunkStore,
    ) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        if let Some(entry) = self.overlay.get(cf_id, key) {
            return Ok(match entry {
                OverlayEntry::Put(val) => Some((key.to_vec(), val.clone())),
                OverlayEntry::Delete => None,
            });
        }
        if self.overlay.is_cf_dropped(cf_id) || self.is_masked_in_lsm(cf_id, key) {
            return Ok(None);
        }
        let val = drive_get_cf(&mut self.lsm, cf_id, key, store)
            .map_err(LimboError::InternalError)?;
        Ok(val.map(|v| (key.to_vec(), v)))
    }

    /// Non-blocking single-step direct point lookup via `LsmEngine::get_cf`.
    pub(crate) fn step_get_merged_exact_async(
        &mut self,
        cf_id: u32,
        key: &[u8],
        async_io: &dyn AsyncSstIo,
        seen_metas: &mut HashSet<(u64, u64, u32)>,
        seen_blocks: &mut HashSet<(u64, u64, u32)>,
    ) -> Result<AsyncStep<Option<(Vec<u8>, Vec<u8>)>>> {
        if let Some(entry) = self.overlay.get(cf_id, key) {
            seen_metas.clear();
            seen_blocks.clear();
            return Ok(AsyncStep::Ready(match entry {
                OverlayEntry::Put(val) => Some((key.to_vec(), val.clone())),
                OverlayEntry::Delete => None,
            }));
        }
        if self.overlay.is_cf_dropped(cf_id) || self.is_masked_in_lsm(cf_id, key) {
            seen_metas.clear();
            seen_blocks.clear();
            return Ok(AsyncStep::Ready(None));
        }
        match step_get_cf_async(&mut self.lsm, cf_id, key, async_io, seen_metas, seen_blocks)
            .map_err(LimboError::InternalError)?
        {
            AsyncStep::Ready(val) => Ok(AsyncStep::Ready(val.map(|v| (key.to_vec(), v)))),
            AsyncStep::Pending(req) => Ok(AsyncStep::Pending(req)),
        }
    }

    #[inline]
    fn find_overlay_ge<'a>(&'a self, cf_id: u32, prefix: &[u8], start_key: &[u8]) -> Option<(&'a [u8], &'a [u8])> {
        self.overlay.cf_map(cf_id).and_then(|map| {
            map.range::<[u8], _>((Bound::Included(start_key), Bound::Unbounded))
                .find_map(|(k, v)| {
                    if !k.starts_with(prefix) {
                        return None;
                    }
                    match v {
                        OverlayEntry::Put(val) => Some((k.as_slice(), val.as_slice())),
                        OverlayEntry::Delete => None,
                    }
                })
        })
    }

    #[inline]
    fn find_overlay_le<'a>(
        &'a self,
        cf_id: u32,
        prefix: &[u8],
        max_key: &[u8],
        inclusive: bool,
    ) -> Option<(&'a [u8], &'a [u8])> {
        if max_key < prefix || (!inclusive && max_key == prefix) {
            return None;
        }
        self.overlay.cf_map(cf_id).and_then(|map| {
            let upper = if inclusive {
                Bound::Included(max_key)
            } else {
                Bound::Excluded(max_key)
            };
            map.range::<[u8], _>((Bound::Included(prefix), upper))
                .rev()
                .find_map(|(k, v)| {
                    if !k.starts_with(prefix) {
                        return None;
                    }
                    match v {
                        OverlayEntry::Put(val) => Some((k.as_slice(), val.as_slice())),
                        OverlayEntry::Delete => None,
                    }
                })
        })
    }

    #[inline]
    fn should_skip_lsm_key(&self, cf_id: u32, key: &[u8]) -> bool {
        self.overlay.get(cf_id, key).is_some() || self.is_masked_in_lsm(cf_id, key)
    }

    pub(crate) fn next_merged_ge(
        &mut self,
        cf_id: u32,
        prefix: &[u8],
        start_key: &[u8],
        store: &dyn SstChunkStore,
        probe: &mut Vec<u8>,
    ) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        let lsm_next = if self.overlay.is_cf_dropped(cf_id) {
            None
        } else {
            probe.clear();
            probe.extend_from_slice(start_key);
            let mut seen_blocks: HashSet<(u64, u64, u32)> = HashSet::new();
            let mut seen_metas: HashSet<(u64, u64, u32)> = HashSet::new();
            let overlay = &self.overlay;
            let cleared_prefixes = &self.cleared_prefixes;
            let lsm = &mut self.lsm;
            enum NextAction {
                Done(Option<(Vec<u8>, Vec<u8>)>),
                Retry,
                NeedMeta(u64, u128, u64, u32),
                NeedBlock(u64, u128, u64, u32),
            }
            loop {
                let action = {
                    let mut cursor = lsm.cursor_cf(cf_id);
                    match cursor
                        .seek_ge_ref(probe)
                        .map_err(|e| LimboError::InternalError(e.to_string()))?
                    {
                        CursorStepRef::Ready(None) => NextAction::Done(None),
                        CursorStepRef::Ready(Some(CursorEntryRef { key: k, value: v })) => {
                            if !k.starts_with(prefix) {
                                NextAction::Done(None)
                            } else if should_skip_lsm_key_parts(overlay, cleared_prefixes, cf_id, k)
                            {
                                probe.clear();
                                probe.extend_from_slice(k);
                                probe.push(0x00);
                                NextAction::Retry
                            } else {
                                NextAction::Done(Some((k.to_vec(), v.to_vec())))
                            }
                        }
                        CursorStepRef::NeedMeta {
                            sst_id,
                            chunk_id,
                            offset,
                            len,
                        } => NextAction::NeedMeta(sst_id, chunk_id, offset, len),
                        CursorStepRef::NeedBlock {
                            sst_id,
                            chunk_id,
                            offset,
                            len,
                        } => NextAction::NeedBlock(sst_id, chunk_id, offset, len),
                    }
                };
                match action {
                    NextAction::Done(res) => break res,
                    NextAction::Retry => continue,
                    NextAction::NeedMeta(sst_id, chunk_id, offset, len) => {
                        record_seen_meta(&mut seen_metas, sst_id, offset, len)
                            .map_err(LimboError::InternalError)?;
                        seen_blocks.clear();
                        let bytes = store
                            .get_range(chunk_id, offset, len)
                            .map_err(LimboError::InternalError)?;
                        lsm.on_meta_loaded(sst_id, &bytes)
                            .map_err(|e| LimboError::InternalError(e.to_string()))?;
                    }
                    NextAction::NeedBlock(sst_id, chunk_id, offset, len) => {
                        record_seen_block(&mut seen_blocks, sst_id, offset, len)
                            .map_err(LimboError::InternalError)?;
                        let bytes = store
                            .get_range(chunk_id, offset, len)
                            .map_err(LimboError::InternalError)?;
                        lsm.on_block_loaded(sst_id, offset, &bytes)
                            .map_err(|e| LimboError::InternalError(e.to_string()))?;
                    }
                }
            }
        };

        let overlay_next = self.find_overlay_ge(cf_id, prefix, start_key);
        Ok(match (overlay_next, lsm_next) {
            (Some((ok, ov)), Some((lk, lv))) => {
                if ok <= lk.as_slice() {
                    Some((ok.to_vec(), ov.to_vec()))
                } else {
                    Some((lk, lv))
                }
            }
            (Some((ok, ov)), None) => Some((ok.to_vec(), ov.to_vec())),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        })
    }

    /// Non-blocking single-step `next_merged_ge` yielding `AsyncStep::Pending`
    /// on cache miss instead of blocking on `store`.
    ///
    /// Persists skipped-key position in `(skip_key, skip_active)` across
    /// `AsyncStep::Pending` yields so tiny block caches cannot livelock.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn step_next_merged_ge_async(
        &mut self,
        cf_id: u32,
        prefix: &[u8],
        start_key: &[u8],
        async_io: &dyn AsyncSstIo,
        skip_key: &mut Vec<u8>,
        skip_active: &mut bool,
        seen_metas: &mut HashSet<(u64, u64, u32)>,
        seen_blocks: &mut HashSet<(u64, u64, u32)>,
    ) -> Result<AsyncStep<Option<(Vec<u8>, Vec<u8>)>>> {
        if !self.overlay.is_cf_dropped(cf_id) {
            loop {
                let target = if *skip_active {
                    skip_key.as_slice()
                } else {
                    start_key
                };
                match step_cursor_op_async(
                    &mut self.lsm,
                    cf_id,
                    async_io,
                    seen_metas,
                    seen_blocks,
                    |c| c.seek_ge(target),
                )
                .map_err(LimboError::InternalError)?
                {
                    AsyncStep::Pending(req) => return Ok(AsyncStep::Pending(req)),
                    AsyncStep::Ready(None) => {
                        *skip_active = false;
                        let ov = self
                            .find_overlay_ge(cf_id, prefix, start_key)
                            .map(|(k, v)| (k.to_vec(), v.to_vec()));
                        return Ok(AsyncStep::Ready(ov));
                    }
                    AsyncStep::Ready(Some((k, v))) => {
                        if !k.starts_with(prefix) {
                            *skip_active = false;
                            let ov = self
                                .find_overlay_ge(cf_id, prefix, start_key)
                                .map(|(ok, ov)| (ok.to_vec(), ov.to_vec()));
                            return Ok(AsyncStep::Ready(ov));
                        }
                        if self.should_skip_lsm_key(cf_id, &k) {
                            skip_key.clear();
                            skip_key.extend_from_slice(&k);
                            skip_key.push(0x00);
                            *skip_active = true;
                            continue;
                        }
                        *skip_active = false;
                        let chosen = match self.find_overlay_ge(cf_id, prefix, start_key) {
                            Some((ok, ov)) if ok <= k.as_slice() => Some((ok.to_vec(), ov.to_vec())),
                            _ => Some((k, v)),
                        };
                        return Ok(AsyncStep::Ready(chosen));
                    }
                }
            }
        }
        *skip_active = false;
        Ok(AsyncStep::Ready(
            self.find_overlay_ge(cf_id, prefix, start_key)
                .map(|(k, v)| (k.to_vec(), v.to_vec())),
        ))
    }

    pub(crate) fn prev_merged_le(
        &mut self,
        cf_id: u32,
        prefix: &[u8],
        max_key: &[u8],
        inclusive: bool,
        store: &dyn SstChunkStore,
        probe: &mut Vec<u8>,
    ) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        let lsm_prev = if self.overlay.is_cf_dropped(cf_id) {
            None
        } else {
            probe.clear();
            probe.extend_from_slice(max_key);
            if inclusive {
                probe.push(0x00);
            }
            let mut seen_blocks: HashSet<(u64, u64, u32)> = HashSet::new();
            let mut seen_metas: HashSet<(u64, u64, u32)> = HashSet::new();
            let overlay = &self.overlay;
            let cleared_prefixes = &self.cleared_prefixes;
            let lsm = &mut self.lsm;
            enum PrevAction {
                Done(Option<(Vec<u8>, Vec<u8>)>),
                Retry,
                NeedMeta(u64, u128, u64, u32),
                NeedBlock(u64, u128, u64, u32),
            }
            loop {
                let action = {
                    let mut cursor = lsm.cursor_cf(cf_id);
                    match cursor
                        .seek_lt_ref(probe)
                        .map_err(|e| LimboError::InternalError(e.to_string()))?
                    {
                        CursorStepRef::Ready(None) => PrevAction::Done(None),
                        CursorStepRef::Ready(Some(CursorEntryRef { key: k, value: v })) => {
                            if !k.starts_with(prefix) {
                                PrevAction::Done(None)
                            } else if should_skip_lsm_key_parts(overlay, cleared_prefixes, cf_id, k)
                            {
                                probe.clear();
                                probe.extend_from_slice(k);
                                PrevAction::Retry
                            } else {
                                PrevAction::Done(Some((k.to_vec(), v.to_vec())))
                            }
                        }
                        CursorStepRef::NeedMeta {
                            sst_id,
                            chunk_id,
                            offset,
                            len,
                        } => PrevAction::NeedMeta(sst_id, chunk_id, offset, len),
                        CursorStepRef::NeedBlock {
                            sst_id,
                            chunk_id,
                            offset,
                            len,
                        } => PrevAction::NeedBlock(sst_id, chunk_id, offset, len),
                    }
                };
                match action {
                    PrevAction::Done(res) => break res,
                    PrevAction::Retry => continue,
                    PrevAction::NeedMeta(sst_id, chunk_id, offset, len) => {
                        record_seen_meta(&mut seen_metas, sst_id, offset, len)
                            .map_err(LimboError::InternalError)?;
                        seen_blocks.clear();
                        let bytes = store
                            .get_range(chunk_id, offset, len)
                            .map_err(LimboError::InternalError)?;
                        lsm.on_meta_loaded(sst_id, &bytes)
                            .map_err(|e| LimboError::InternalError(e.to_string()))?;
                    }
                    PrevAction::NeedBlock(sst_id, chunk_id, offset, len) => {
                        record_seen_block(&mut seen_blocks, sst_id, offset, len)
                            .map_err(LimboError::InternalError)?;
                        let bytes = store
                            .get_range(chunk_id, offset, len)
                            .map_err(LimboError::InternalError)?;
                        lsm.on_block_loaded(sst_id, offset, &bytes)
                            .map_err(|e| LimboError::InternalError(e.to_string()))?;
                    }
                }
            }
        };

        let overlay_prev = self.find_overlay_le(cf_id, prefix, max_key, inclusive);
        Ok(match (overlay_prev, lsm_prev) {
            (Some((ok, ov)), Some((lk, lv))) => {
                if ok >= lk.as_slice() {
                    Some((ok.to_vec(), ov.to_vec()))
                } else {
                    Some((lk, lv))
                }
            }
            (Some((ok, ov)), None) => Some((ok.to_vec(), ov.to_vec())),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        })
    }

    /// Non-blocking single-step `prev_merged_le` yielding `AsyncStep::Pending`
    /// on cache miss instead of blocking on `store`.
    ///
    /// Persists skipped-key position in `(skip_key, skip_active)` across
    /// `AsyncStep::Pending` yields so tiny block caches cannot livelock.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn step_prev_merged_le_async(
        &mut self,
        cf_id: u32,
        prefix: &[u8],
        max_key: &[u8],
        inclusive: bool,
        async_io: &dyn AsyncSstIo,
        probe: &mut Vec<u8>,
        skip_key: &mut Vec<u8>,
        skip_active: &mut bool,
        seen_metas: &mut HashSet<(u64, u64, u32)>,
        seen_blocks: &mut HashSet<(u64, u64, u32)>,
    ) -> Result<AsyncStep<Option<(Vec<u8>, Vec<u8>)>>> {
        if !self.overlay.is_cf_dropped(cf_id) {
            if !*skip_active && inclusive {
                probe.clear();
                probe.extend_from_slice(max_key);
                probe.push(0x00);
            }
            loop {
                let target = if *skip_active {
                    skip_key.as_slice()
                } else if inclusive {
                    probe.as_slice()
                } else {
                    max_key
                };
                match step_cursor_op_async(
                    &mut self.lsm,
                    cf_id,
                    async_io,
                    seen_metas,
                    seen_blocks,
                    |c| c.seek_lt(target),
                )
                .map_err(LimboError::InternalError)?
                {
                    AsyncStep::Pending(req) => return Ok(AsyncStep::Pending(req)),
                    AsyncStep::Ready(None) => {
                        *skip_active = false;
                        let ov = self
                            .find_overlay_le(cf_id, prefix, max_key, inclusive)
                            .map(|(k, v)| (k.to_vec(), v.to_vec()));
                        return Ok(AsyncStep::Ready(ov));
                    }
                    AsyncStep::Ready(Some((k, v))) => {
                        if !k.starts_with(prefix) {
                            *skip_active = false;
                            let ov = self
                                .find_overlay_le(cf_id, prefix, max_key, inclusive)
                                .map(|(ok, ov)| (ok.to_vec(), ov.to_vec()));
                            return Ok(AsyncStep::Ready(ov));
                        }
                        if self.should_skip_lsm_key(cf_id, &k) {
                            skip_key.clear();
                            skip_key.extend_from_slice(&k);
                            *skip_active = true;
                            continue;
                        }
                        *skip_active = false;
                        let chosen = match self.find_overlay_le(cf_id, prefix, max_key, inclusive) {
                            Some((ok, ov)) if ok >= k.as_slice() => Some((ok.to_vec(), ov.to_vec())),
                            _ => Some((k, v)),
                        };
                        return Ok(AsyncStep::Ready(chosen));
                    }
                }
            }
        }
        *skip_active = false;
        Ok(AsyncStep::Ready(
            self.find_overlay_le(cf_id, prefix, max_key, inclusive)
                .map(|(k, v)| (k.to_vec(), v.to_vec())),
        ))
    }

    /// Non-blocking single-step `last_merged` yielding `AsyncStep::Pending` on
    /// cache miss instead of blocking on `store`.
    ///
    /// Persists skipped-key position in `(skip_key, skip_active)` across
    /// `AsyncStep::Pending` yields so tiny block caches cannot livelock.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn step_last_merged_async(
        &mut self,
        cf_id: u32,
        prefix: &[u8],
        async_io: &dyn AsyncSstIo,
        probe: &mut Vec<u8>,
        skip_key: &mut Vec<u8>,
        skip_active: &mut bool,
        seen_metas: &mut HashSet<(u64, u64, u32)>,
        seen_blocks: &mut HashSet<(u64, u64, u32)>,
    ) -> Result<AsyncStep<Option<(Vec<u8>, Vec<u8>)>>> {
        if let Some(end) = Self::prefix_end(prefix) {
            return self.step_prev_merged_le_async(
                cf_id,
                prefix,
                &end,
                false,
                async_io,
                probe,
                skip_key,
                skip_active,
                seen_metas,
                seen_blocks,
            );
        }
        fn overlay_last<'a>(
            s: &'a EngineState,
            cf_id: u32,
            prefix: &[u8],
        ) -> Option<(&'a [u8], &'a [u8])> {
            s.overlay.cf_map(cf_id).and_then(|map| {
                map.range::<[u8], _>((Bound::Included(prefix), Bound::Unbounded))
                    .rev()
                    .find_map(|(k, v)| match v {
                        OverlayEntry::Put(val) => Some((k.as_slice(), val.as_slice())),
                        OverlayEntry::Delete => None,
                    })
            })
        }
        if !self.overlay.is_cf_dropped(cf_id) {
            loop {
                let use_skip = *skip_active;
                let step = step_cursor_op_async(
                    &mut self.lsm,
                    cf_id,
                    async_io,
                    seen_metas,
                    seen_blocks,
                    |c| if use_skip { c.seek_lt(skip_key) } else { c.last() },
                )
                .map_err(LimboError::InternalError)?;
                match step {
                    AsyncStep::Pending(req) => return Ok(AsyncStep::Pending(req)),
                    AsyncStep::Ready(None) => {
                        *skip_active = false;
                        return Ok(AsyncStep::Ready(
                            overlay_last(self, cf_id, prefix).map(|(k, v)| (k.to_vec(), v.to_vec())),
                        ));
                    }
                    AsyncStep::Ready(Some((k, v))) => {
                        if !k.starts_with(prefix) {
                            *skip_active = false;
                            return Ok(AsyncStep::Ready(
                                overlay_last(self, cf_id, prefix)
                                    .map(|(ok, ov)| (ok.to_vec(), ov.to_vec())),
                            ));
                        }
                        if self.should_skip_lsm_key(cf_id, &k) {
                            skip_key.clear();
                            skip_key.extend_from_slice(&k);
                            *skip_active = true;
                            continue;
                        }
                        *skip_active = false;
                        let chosen = match overlay_last(self, cf_id, prefix) {
                            Some((ok, ov)) if ok >= k.as_slice() => {
                                Some((ok.to_vec(), ov.to_vec()))
                            }
                            _ => Some((k, v)),
                        };
                        return Ok(AsyncStep::Ready(chosen));
                    }
                }
            }
        }
        *skip_active = false;
        Ok(AsyncStep::Ready(
            overlay_last(self, cf_id, prefix).map(|(k, v)| (k.to_vec(), v.to_vec())),
        ))
    }

    pub(crate) fn last_merged(
        &mut self,
        cf_id: u32,
        prefix: &[u8],
        store: &dyn SstChunkStore,
        probe: &mut Vec<u8>,
    ) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        if let Some(end) = Self::prefix_end(prefix) {
            return self.prev_merged_le(cf_id, prefix, &end, false, store, probe);
        }
        let lsm_last = if self.overlay.is_cf_dropped(cf_id) {
            None
        } else {
            let mut seen_blocks: HashSet<(u64, u64, u32)> = HashSet::new();
            let mut seen_metas: HashSet<(u64, u64, u32)> = HashSet::new();
            let mut use_probe = false;
            let overlay = &self.overlay;
            let cleared_prefixes = &self.cleared_prefixes;
            let lsm = &mut self.lsm;
            enum LastAction {
                Done(Option<(Vec<u8>, Vec<u8>)>),
                Retry,
                NeedMeta(u64, u128, u64, u32),
                NeedBlock(u64, u128, u64, u32),
            }
            loop {
                let action = {
                    let mut cursor = lsm.cursor_cf(cf_id);
                    let step = if use_probe {
                        cursor.seek_lt_ref(probe)
                    } else {
                        cursor.last_ref()
                    }
                    .map_err(|e| LimboError::InternalError(e.to_string()))?;
                    match step {
                        CursorStepRef::Ready(None) => LastAction::Done(None),
                        CursorStepRef::Ready(Some(CursorEntryRef { key: k, value: v })) => {
                            if !k.starts_with(prefix) {
                                LastAction::Done(None)
                            } else if should_skip_lsm_key_parts(overlay, cleared_prefixes, cf_id, k)
                            {
                                probe.clear();
                                probe.extend_from_slice(k);
                                use_probe = true;
                                LastAction::Retry
                            } else {
                                LastAction::Done(Some((k.to_vec(), v.to_vec())))
                            }
                        }
                        CursorStepRef::NeedMeta {
                            sst_id,
                            chunk_id,
                            offset,
                            len,
                        } => LastAction::NeedMeta(sst_id, chunk_id, offset, len),
                        CursorStepRef::NeedBlock {
                            sst_id,
                            chunk_id,
                            offset,
                            len,
                        } => LastAction::NeedBlock(sst_id, chunk_id, offset, len),
                    }
                };
                match action {
                    LastAction::Done(res) => break res,
                    LastAction::Retry => continue,
                    LastAction::NeedMeta(sst_id, chunk_id, offset, len) => {
                        record_seen_meta(&mut seen_metas, sst_id, offset, len)
                            .map_err(LimboError::InternalError)?;
                        seen_blocks.clear();
                        let bytes = store
                            .get_range(chunk_id, offset, len)
                            .map_err(LimboError::InternalError)?;
                        lsm.on_meta_loaded(sst_id, &bytes)
                            .map_err(|e| LimboError::InternalError(e.to_string()))?;
                    }
                    LastAction::NeedBlock(sst_id, chunk_id, offset, len) => {
                        record_seen_block(&mut seen_blocks, sst_id, offset, len)
                            .map_err(LimboError::InternalError)?;
                        let bytes = store
                            .get_range(chunk_id, offset, len)
                            .map_err(LimboError::InternalError)?;
                        lsm.on_block_loaded(sst_id, offset, &bytes)
                            .map_err(|e| LimboError::InternalError(e.to_string()))?;
                    }
                }
            }
        };
        let overlay_last = self.overlay.cf_map(cf_id).and_then(|map| {
            map.range::<[u8], _>((Bound::Included(prefix), Bound::Unbounded))
                .rev()
                .find_map(|(k, v)| match v {
                    OverlayEntry::Put(val) => Some((k.as_slice(), val.as_slice())),
                    OverlayEntry::Delete => None,
                })
        });
        Ok(match (overlay_last, lsm_last) {
            (Some((ok, ov)), Some((lk, lv))) => {
                if ok >= lk.as_slice() {
                    Some((ok.to_vec(), ov.to_vec()))
                } else {
                    Some((lk, lv))
                }
            }
            (Some((ok, ov)), None) => Some((ok.to_vec(), ov.to_vec())),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        })
    }

    /// Fill up to `limit` live merged entries `>= start_key` within `prefix`,
    /// reusing caller-owned scratch buffers to avoid per-row heap allocations.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn fetch_merged_forward_batch(
        &mut self,
        cf_id: u32,
        prefix: &[u8],
        start_key: &[u8],
        limit: usize,
        store: &dyn SstChunkStore,
        lsm_batch: &mut Vec<(Vec<u8>, Vec<u8>)>,
        lsm_resume: &mut Vec<u8>,
        overlay_resume: &mut Vec<u8>,
        out: &mut Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Result<()> {
        if limit == 0 {
            return Ok(());
        }
        lsm_batch.clear();
        lsm_resume.clear();
        lsm_resume.extend_from_slice(start_key);
        let mut lsm_done = self.overlay.is_cf_dropped(cf_id);
        let mut lsm_idx = 0usize;

        overlay_resume.clear();
        overlay_resume.extend_from_slice(start_key);
        let mut overlay_done = self.overlay.cf_map(cf_id).is_none();

        while out.len() < limit {
            if !lsm_done && lsm_idx >= lsm_batch.len() {
                lsm_batch.clear();
                lsm_idx = 0;
                lsm_done = drive_cursor_batch_forward_with_scratch(
                    &mut self.lsm,
                    cf_id,
                    prefix,
                    COUNT_BATCH_SIZE,
                    store,
                    lsm_resume,
                    lsm_batch,
                )
                .map_err(LimboError::InternalError)?;
                if lsm_batch.is_empty() {
                    lsm_done = true;
                }
            }

            while lsm_idx < lsm_batch.len()
                && self.should_skip_lsm_key(cf_id, &lsm_batch[lsm_idx].0)
            {
                lsm_idx += 1;
            }
            if !lsm_done && lsm_idx >= lsm_batch.len() {
                continue;
            }

            let ov_next = if overlay_done {
                None
            } else {
                self.find_overlay_ge(cf_id, prefix, overlay_resume.as_slice())
            };
            if ov_next.is_none() {
                overlay_done = true;
            }

            let lsm_next = lsm_batch.get(lsm_idx);
            match (ov_next, lsm_next) {
                (Some((ok, ov)), Some((lk, _))) if ok <= lk.as_slice() => {
                    overlay_resume.clear();
                    overlay_resume.extend_from_slice(ok);
                    overlay_resume.push(0x00);
                    out.push((ok.to_vec(), ov.to_vec()));
                }
                (Some(_), Some(_)) => {
                    let entry = std::mem::take(&mut lsm_batch[lsm_idx]);
                    lsm_idx += 1;
                    out.push(entry);
                }
                (Some((ok, ov)), None) => {
                    overlay_resume.clear();
                    overlay_resume.extend_from_slice(ok);
                    overlay_resume.push(0x00);
                    out.push((ok.to_vec(), ov.to_vec()));
                }
                (None, Some(_)) => {
                    let entry = std::mem::take(&mut lsm_batch[lsm_idx]);
                    lsm_idx += 1;
                    out.push(entry);
                }
                (None, None) => break,
            }
        }
        Ok(())
    }

    /// Fill up to `limit` live merged entries `< max_key` (descending) within
    /// `prefix`, reusing caller-owned scratch buffers.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn fetch_merged_backward_batch(
        &mut self,
        cf_id: u32,
        prefix: &[u8],
        max_key: &[u8],
        limit: usize,
        store: &dyn SstChunkStore,
        lsm_batch: &mut Vec<(Vec<u8>, Vec<u8>)>,
        lsm_resume: &mut Vec<u8>,
        overlay_resume: &mut Vec<u8>,
        out: &mut Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Result<()> {
        if limit == 0 {
            return Ok(());
        }
        lsm_batch.clear();
        lsm_resume.clear();
        lsm_resume.extend_from_slice(max_key);
        let mut lsm_done = self.overlay.is_cf_dropped(cf_id);
        let mut lsm_idx = 0usize;

        overlay_resume.clear();
        overlay_resume.extend_from_slice(max_key);
        let mut overlay_done = self.overlay.cf_map(cf_id).is_none();

        while out.len() < limit {
            if !lsm_done && lsm_idx >= lsm_batch.len() {
                lsm_batch.clear();
                lsm_idx = 0;
                lsm_done = drive_cursor_batch_backward_with_scratch(
                    &mut self.lsm,
                    cf_id,
                    prefix,
                    COUNT_BATCH_SIZE,
                    store,
                    lsm_resume,
                    lsm_batch,
                )
                .map_err(LimboError::InternalError)?;
                if lsm_batch.is_empty() {
                    lsm_done = true;
                }
            }

            while lsm_idx < lsm_batch.len()
                && self.should_skip_lsm_key(cf_id, &lsm_batch[lsm_idx].0)
            {
                lsm_idx += 1;
            }
            if !lsm_done && lsm_idx >= lsm_batch.len() {
                continue;
            }

            let ov_prev = if overlay_done {
                None
            } else {
                self.find_overlay_le(cf_id, prefix, overlay_resume.as_slice(), false)
            };
            if ov_prev.is_none() {
                overlay_done = true;
            }

            let lsm_prev = lsm_batch.get(lsm_idx);
            match (ov_prev, lsm_prev) {
                (Some((ok, ov)), Some((lk, _))) if ok >= lk.as_slice() => {
                    overlay_resume.clear();
                    overlay_resume.extend_from_slice(ok);
                    out.push((ok.to_vec(), ov.to_vec()));
                }
                (Some(_), Some(_)) => {
                    let entry = std::mem::take(&mut lsm_batch[lsm_idx]);
                    lsm_idx += 1;
                    out.push(entry);
                }
                (Some((ok, ov)), None) => {
                    overlay_resume.clear();
                    overlay_resume.extend_from_slice(ok);
                    out.push((ok.to_vec(), ov.to_vec()));
                }
                (None, Some(_)) => {
                    let entry = std::mem::take(&mut lsm_batch[lsm_idx]);
                    lsm_idx += 1;
                    out.push(entry);
                }
                (None, None) => break,
            }
        }
        Ok(())
    }

    pub(crate) fn count_overlay_prefix(&self, cf_id: u32, prefix: &[u8]) -> usize {
        let mut count = 0usize;
        if let Some(map) = self.overlay.cf_map(cf_id) {
            for (k, v) in map.range::<[u8], _>((Bound::Included(prefix), Bound::Unbounded)) {
                if !k.starts_with(prefix) {
                    break;
                }
                if matches!(v, OverlayEntry::Put(_)) {
                    count += 1;
                }
            }
        }
        count
    }

    /// Non-blocking stateful LSM count loop resuming from `resume` and
    /// accumulating live unmasked entries into `count`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn step_count_lsm_async(
        &mut self,
        cf_id: u32,
        prefix: &[u8],
        async_io: &dyn AsyncSstIo,
        resume: &mut Vec<u8>,
        count: &mut usize,
        seen_metas: &mut HashSet<(u64, u64, u32)>,
        seen_blocks: &mut HashSet<(u64, u64, u32)>,
    ) -> Result<AsyncStep<usize>> {
        if self.overlay.is_cf_dropped(cf_id) {
            return Ok(AsyncStep::Ready(*count));
        }
        let overlay = &self.overlay;
        let cleared_prefixes = &self.cleared_prefixes;
        let lsm = &mut self.lsm;
        enum StepAction {
            Continue,
            Done,
            NeedMeta(u64, u128, u64, u32),
            NeedBlock(u64, u128, u64, u32),
        }
        loop {
            let action = {
                let mut cursor = lsm.cursor_cf(cf_id);
                match cursor
                    .seek_ge_ref(resume)
                    .map_err(|e| LimboError::InternalError(e.to_string()))?
                {
                    CursorStepRef::Ready(None) => StepAction::Done,
                    CursorStepRef::Ready(Some(CursorEntryRef { key: k, .. })) => {
                        seen_metas.clear();
                        seen_blocks.clear();
                        if !k.starts_with(prefix) {
                            StepAction::Done
                        } else {
                            if !should_skip_lsm_key_parts(overlay, cleared_prefixes, cf_id, k) {
                                *count += 1;
                            }
                            resume.clear();
                            resume.extend_from_slice(k);
                            resume.push(0x00);
                            StepAction::Continue
                        }
                    }
                    CursorStepRef::NeedMeta {
                        sst_id,
                        chunk_id,
                        offset,
                        len,
                    } => StepAction::NeedMeta(sst_id, chunk_id, offset, len),
                    CursorStepRef::NeedBlock {
                        sst_id,
                        chunk_id,
                        offset,
                        len,
                    } => StepAction::NeedBlock(sst_id, chunk_id, offset, len),
                }
            };
            match action {
                StepAction::Continue => continue,
                StepAction::Done => {
                    seen_metas.clear();
                    seen_blocks.clear();
                    return Ok(AsyncStep::Ready(*count));
                }
                StepAction::NeedMeta(sst_id, chunk_id, offset, len) => {
                    record_seen_meta(seen_metas, sst_id, offset, len)
                        .map_err(LimboError::InternalError)?;
                    seen_blocks.clear();
                    return Ok(AsyncStep::Pending(async_io.submit_read(
                        SstReadKind::Meta,
                        sst_id,
                        chunk_id,
                        offset,
                        len,
                    )));
                }
                StepAction::NeedBlock(sst_id, chunk_id, offset, len) => {
                    record_seen_block(seen_blocks, sst_id, offset, len)
                        .map_err(LimboError::InternalError)?;
                    return Ok(AsyncStep::Pending(async_io.submit_read(
                        SstReadKind::Block,
                        sst_id,
                        chunk_id,
                        offset,
                        len,
                    )));
                }
            }
        }
    }

    /// Count all live merged keys matching `prefix` using borrowed `LsmCursor`
    /// forward iteration (zero per-row key/value allocations).
    pub(crate) fn count_merged(
        &mut self,
        cf_id: u32,
        prefix: &[u8],
        store: &dyn SstChunkStore,
    ) -> Result<usize> {
        let mut count = self.count_overlay_prefix(cf_id, prefix);
        if !self.overlay.is_cf_dropped(cf_id) {
            let mut resume = prefix.to_vec();
            let mut seen_blocks: HashSet<(u64, u64, u32)> = HashSet::new();
            let mut seen_metas: HashSet<(u64, u64, u32)> = HashSet::new();
            let overlay = &self.overlay;
            let cleared_prefixes = &self.cleared_prefixes;
            let lsm = &mut self.lsm;
            loop {
                let mut need_io = None;
                let mut exhausted = false;
                {
                    let mut cursor = lsm.cursor_cf(cf_id);
                    let mut step = cursor
                        .seek_ge_ref(&resume)
                        .map_err(|e| LimboError::InternalError(e.to_string()))?;
                    loop {
                        match step {
                            CursorStepRef::Ready(None) => {
                                exhausted = true;
                                break;
                            }
                            CursorStepRef::Ready(Some(CursorEntryRef { key: k, .. })) => {
                                seen_blocks.clear();
                                seen_metas.clear();
                                if !k.starts_with(prefix) {
                                    exhausted = true;
                                    break;
                                }
                                if !should_skip_lsm_key_parts(overlay, cleared_prefixes, cf_id, k) {
                                    count += 1;
                                }
                                resume.clear();
                                resume.extend_from_slice(k);
                                resume.push(0x00);
                                step = cursor
                                    .next_ref()
                                    .map_err(|e| LimboError::InternalError(e.to_string()))?;
                            }
                            CursorStepRef::NeedMeta {
                                sst_id,
                                chunk_id,
                                offset,
                                len,
                            } => {
                                need_io = Some((true, sst_id, chunk_id, offset, len));
                                break;
                            }
                            CursorStepRef::NeedBlock {
                                sst_id,
                                chunk_id,
                                offset,
                                len,
                            } => {
                                need_io = Some((false, sst_id, chunk_id, offset, len));
                                break;
                            }
                        }
                    }
                }
                match need_io {
                    None if exhausted => break,
                    None => continue,
                    Some((true, sst_id, chunk_id, offset, len)) => {
                        record_seen_meta(&mut seen_metas, sst_id, offset, len)
                            .map_err(LimboError::InternalError)?;
                        seen_blocks.clear();
                        let bytes = store
                            .get_range(chunk_id, offset, len)
                            .map_err(LimboError::InternalError)?;
                        lsm.on_meta_loaded(sst_id, &bytes)
                            .map_err(|e| LimboError::InternalError(e.to_string()))?;
                    }
                    Some((false, sst_id, chunk_id, offset, len)) => {
                        record_seen_block(&mut seen_blocks, sst_id, offset, len)
                            .map_err(LimboError::InternalError)?;
                        let bytes = store
                            .get_range(chunk_id, offset, len)
                            .map_err(LimboError::InternalError)?;
                        lsm.on_block_loaded(sst_id, offset, &bytes)
                            .map_err(|e| LimboError::InternalError(e.to_string()))?;
                    }
                }
            }
        }
        Ok(count)
    }

    /// O(1) table clear without materializing per-row tombstones:
    /// - Exclusive non-default CFs: drops the entire CF via `overlay.drop_cf`.
    /// - Shared CFs (including CF `0` and interleaved CFs): emits a single
    ///   `overlay.clear_prefix(cf_id, prefix)` marker.
    pub(crate) fn clear_table_locked(&mut self, root_page: i64) -> Result<()> {
        let Some(binding) = self.bindings.get(&root_page).cloned() else {
            if self.auto_register_bindings {
                return Ok(());
            }
            return Err(LimboError::InternalError(format!(
                "unregistered root_page {root_page} in clear_table"
            )));
        };
        let cf_id = binding.cf_id;
        if self.is_exclusive_cf(root_page, cf_id) {
            self.overlay.drop_cf(cf_id);
        } else if matches!(binding.key_layout, crate::engine::KeyLayout::Interleaved { .. }) {
            return Err(LimboError::InternalError(
                "clearing a single table inside a shared interleaved CF is not supported"
                    .to_string(),
            ));
        } else {
            let prefix = binding.full_prefix();
            self.overlay.clear_prefix(cf_id, prefix);
        }
        self.bump_epoch();
        Ok(())
    }
}
