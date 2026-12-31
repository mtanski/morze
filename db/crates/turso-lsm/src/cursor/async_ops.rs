//! Non-blocking `IOResult::IO` helpers for [`MorzeCursor`].

use std::collections::HashSet;
use std::ops::Bound;
use std::sync::Arc;

use morze_lsm::CursorStep;
use turso_core::types::{IOResult, SeekOp, SeekResult};
use turso_core::{LimboError, Result};

use super::{IOResultOr, MorzeCursor, PrefetchDir, PREFETCH_BATCH};
use crate::async_io::{AsyncSstIo, SstReadKind};
use crate::engine::{EngineState, StateAccess, TableBinding};
use crate::overlay::OverlayEntry;
use crate::store::AsyncStep;

fn is_masked_in_parts(
    overlay: &crate::overlay::TxnOverlay,
    cleared_prefixes: &std::collections::BTreeMap<
        u32,
        std::collections::BTreeMap<Vec<u8>, std::collections::BTreeSet<Vec<u8>>>,
    >,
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

fn find_overlay_ge<'a>(
    overlay: &'a crate::overlay::TxnOverlay,
    cf_id: u32,
    prefix: &[u8],
    start_key: &[u8],
    filter_binding: Option<&TableBinding>,
) -> Option<(&'a [u8], &'a [u8])> {
    overlay.cf_map(cf_id).and_then(|map| {
        map.range::<[u8], _>((Bound::Included(start_key), Bound::Unbounded))
            .take_while(|(k, _)| k.starts_with(prefix))
            .find_map(|(k, v)| match v {
                OverlayEntry::Put(val)
                    if filter_binding.is_none_or(|b| b.matches_key(k.as_slice())) =>
                {
                    Some((k.as_slice(), val.as_slice()))
                }
                _ => None,
            })
    })
}

fn find_overlay_le<'a>(
    overlay: &'a crate::overlay::TxnOverlay,
    cf_id: u32,
    prefix: &[u8],
    max_key: &[u8],
    filter_binding: Option<&TableBinding>,
) -> Option<(&'a [u8], &'a [u8])> {
    if max_key <= prefix {
        return None;
    }
    overlay.cf_map(cf_id).and_then(|map| {
        map.range::<[u8], _>((Bound::Included(prefix), Bound::Excluded(max_key)))
            .rev()
            .take_while(|(k, _)| k.starts_with(prefix))
            .find_map(|(k, v)| match v {
                OverlayEntry::Put(val)
                    if filter_binding.is_none_or(|b| b.matches_key(k.as_slice())) =>
                {
                    Some((k.as_slice(), val.as_slice()))
                }
                _ => None,
            })
    })
}

fn record_async_miss(
    seen_metas: &mut HashSet<(u64, u64, u32)>,
    seen_blocks: &mut HashSet<(u64, u64, u32)>,
    kind: SstReadKind,
    sst_id: u64,
    offset: u64,
    len: u32,
) -> std::result::Result<(), String> {
    match kind {
        SstReadKind::Meta => {
            if !seen_metas.insert((sst_id, offset, len)) {
                return Err(format!(
                    "SST meta cache miss loop on sst_id={sst_id} offset={offset} len={len}"
                ));
            }
            seen_blocks.clear();
        }
        SstReadKind::Block => {
            if !seen_blocks.insert((sst_id, offset, len)) {
                return Err(format!(
                    "SST block cache miss loop on sst_id={sst_id} offset={offset} len={len}"
                ));
            }
        }
    }
    Ok(())
}

/// Compute the inclusive start key for `SeekOp::GT` into `out`, returning
/// `false` when no key can exceed `seek_key` (all-`0xFF` index prefix).
pub(super) fn write_gt_start(seek_key: &[u8], is_index: bool, out: &mut Vec<u8>) -> bool {
    if is_index {
        match EngineState::prefix_end(seek_key) {
            Some(end) => {
                out.clear();
                out.extend_from_slice(&end);
                true
            }
            None => false,
        }
    } else {
        out.clear();
        out.extend_from_slice(seek_key);
        out.push(0x00);
        true
    }
}

impl<S: StateAccess> MorzeCursor<S> {
    pub(super) fn clear_io_state(&mut self) {
        self.pending_read = None;
        self.seen_metas.clear();
        self.seen_blocks.clear();
        self.count_accum = None;
        self.async_skip_active = false;
    }

    pub(super) fn seek_with_encoded_key_async(
        &mut self,
        seek_key: &[u8],
        op: SeekOp,
        aio: &Arc<dyn AsyncSstIo>,
    ) -> IOResultOr<SeekResult> {
        let cf_id = self.binding.cf_id;
        let prefix = &self.prefix;
        let is_index = self.binding.is_index;
        let filter_binding = if self.is_interleaved() {
            Some(&self.binding)
        } else {
            None
        };
        let mut probe = std::mem::take(&mut self.probe_buf);
        let mut skip_key = std::mem::take(&mut self.async_skip_key);
        let mut skip_active = self.async_skip_active;
        let mut seen_metas = std::mem::take(&mut self.seen_metas);
        let mut seen_blocks = std::mem::take(&mut self.seen_blocks);

        let res = self.state.with_state_mut(|s| -> Result<_> {
            let step = match op {
                SeekOp::GE { eq_only } => {
                    let s_res = loop {
                        let start_owned = if skip_active {
                            Some(skip_key.clone())
                        } else {
                            None
                        };
                        let start = start_owned.as_deref().unwrap_or(seek_key);
                        let step = s.step_next_merged_ge_async(
                            cf_id,
                            prefix,
                            start,
                            aio.as_ref(),
                            &mut skip_key,
                            &mut skip_active,
                            &mut seen_metas,
                            &mut seen_blocks,
                        )?;
                        match step {
                            AsyncStep::Ready(Some((ref k, _)))
                                if filter_binding.is_some_and(|b| !b.matches_key(k)) =>
                            {
                                skip_key.clear();
                                skip_key.extend_from_slice(k);
                                skip_key.push(0x00);
                                skip_active = true;
                            }
                            other => break other,
                        }
                    };
                    return Ok(match s_res {
                        AsyncStep::Pending(req) => AsyncStep::Pending(req),
                        AsyncStep::Ready(found) => {
                            let matched = found
                                .as_ref()
                                .is_some_and(|e| !eq_only || e.0.starts_with(seek_key));
                            AsyncStep::Ready((found, matched))
                        }
                    });
                }
                SeekOp::GT => {
                    if write_gt_start(seek_key, is_index, &mut probe) {
                        loop {
                            let start_owned = if skip_active {
                                Some(skip_key.clone())
                            } else {
                                None
                            };
                            let start = start_owned.as_deref().unwrap_or(probe.as_slice());
                            let step = s.step_next_merged_ge_async(
                                cf_id,
                                prefix,
                                start,
                                aio.as_ref(),
                                &mut skip_key,
                                &mut skip_active,
                                &mut seen_metas,
                                &mut seen_blocks,
                            )?;
                            match step {
                                AsyncStep::Ready(Some((ref k, _)))
                                    if filter_binding.is_some_and(|b| !b.matches_key(k)) =>
                                {
                                    skip_key.clear();
                                    skip_key.extend_from_slice(k);
                                    skip_key.push(0x00);
                                    skip_active = true;
                                }
                                other => break other,
                            }
                        }
                    } else {
                        skip_active = false;
                        AsyncStep::Ready(None)
                    }
                }
                SeekOp::LE { eq_only } => {
                    let s_res = if is_index {
                        match EngineState::prefix_end(seek_key) {
                            Some(end) => s.step_prev_merged_le_async(
                                cf_id,
                                prefix,
                                &end,
                                false,
                                aio.as_ref(),
                                &mut probe,
                                &mut skip_key,
                                &mut skip_active,
                                &mut seen_metas,
                                &mut seen_blocks,
                            )?,
                            None => s.step_last_merged_async(
                                cf_id,
                                prefix,
                                aio.as_ref(),
                                &mut probe,
                                &mut skip_key,
                                &mut skip_active,
                                &mut seen_metas,
                                &mut seen_blocks,
                            )?,
                        }
                    } else {
                        loop {
                            let (bound, inclusive) = if skip_active {
                                (skip_key.clone(), false)
                            } else {
                                (seek_key.to_vec(), true)
                            };
                            let step = s.step_prev_merged_le_async(
                                cf_id,
                                prefix,
                                &bound,
                                inclusive,
                                aio.as_ref(),
                                &mut probe,
                                &mut skip_key,
                                &mut skip_active,
                                &mut seen_metas,
                                &mut seen_blocks,
                            )?;
                            match step {
                                AsyncStep::Ready(Some((ref k, _)))
                                    if filter_binding.is_some_and(|b| !b.matches_key(k)) =>
                                {
                                    skip_key.clear();
                                    skip_key.extend_from_slice(k);
                                    skip_active = true;
                                }
                                other => break other,
                            }
                        }
                    };
                    return Ok(match s_res {
                        AsyncStep::Pending(req) => AsyncStep::Pending(req),
                        AsyncStep::Ready(found) => {
                            let matched = found
                                .as_ref()
                                .is_some_and(|e| !eq_only || e.0.starts_with(seek_key));
                            AsyncStep::Ready((found, matched))
                        }
                    });
                }
                SeekOp::LT => loop {
                    let bound = if skip_active {
                        skip_key.clone()
                    } else {
                        seek_key.to_vec()
                    };
                    let step = s.step_prev_merged_le_async(
                        cf_id,
                        prefix,
                        &bound,
                        false,
                        aio.as_ref(),
                        &mut probe,
                        &mut skip_key,
                        &mut skip_active,
                        &mut seen_metas,
                        &mut seen_blocks,
                    )?;
                    match step {
                        AsyncStep::Ready(Some((ref k, _)))
                            if filter_binding.is_some_and(|b| !b.matches_key(k)) =>
                        {
                            skip_key.clear();
                            skip_key.extend_from_slice(k);
                            skip_active = true;
                        }
                        other => break other,
                    }
                },
            };
            Ok(match step {
                AsyncStep::Pending(req) => AsyncStep::Pending(req),
                AsyncStep::Ready(found) => {
                    let matched = found.is_some();
                    AsyncStep::Ready((found, matched))
                }
            })
        });

        self.seen_metas = seen_metas;
        self.seen_blocks = seen_blocks;
        self.probe_buf = probe;
        self.async_skip_key = skip_key;
        match res {
            Ok(Ok(AsyncStep::Pending(req))) => {
                self.async_skip_active = skip_active;
                let io = req.io_completions();
                self.pending_read = Some(req);
                Ok(IOResult::IO(io))
            }
            Ok(Ok(AsyncStep::Ready((found, matched)))) => {
                self.async_skip_active = false;
                self.set_current(found);
                Ok(IOResult::Done(if matched {
                    SeekResult::Found
                } else {
                    SeekResult::NotFound
                }))
            }
            Ok(Err(e)) | Err(e) => {
                self.async_skip_active = false;
                self.seen_metas.clear();
                self.seen_blocks.clear();
                Err(Box::new(e))
            }
        }
    }

    pub(super) fn step_last_async(&mut self, aio: &Arc<dyn AsyncSstIo>) -> IOResultOr<()> {
        let filter_binding = if self.is_interleaved() {
            Some(&self.binding)
        } else {
            None
        };
        let mut probe = std::mem::take(&mut self.probe_buf);
        let mut skip_key = std::mem::take(&mut self.async_skip_key);
        let mut skip_active = self.async_skip_active;
        let mut seen_metas = std::mem::take(&mut self.seen_metas);
        let mut seen_blocks = std::mem::take(&mut self.seen_blocks);
        let res = self.state.with_state_mut(|s| -> Result<_> {
            let mut step = if skip_active && filter_binding.is_some() {
                let bound = skip_key.clone();
                s.step_prev_merged_le_async(
                    self.binding.cf_id,
                    &self.prefix,
                    &bound,
                    false,
                    aio.as_ref(),
                    &mut probe,
                    &mut skip_key,
                    &mut skip_active,
                    &mut seen_metas,
                    &mut seen_blocks,
                )?
            } else {
                s.step_last_merged_async(
                    self.binding.cf_id,
                    &self.prefix,
                    aio.as_ref(),
                    &mut probe,
                    &mut skip_key,
                    &mut skip_active,
                    &mut seen_metas,
                    &mut seen_blocks,
                )?
            };
            while let Some(fb) = filter_binding {
                match step {
                    AsyncStep::Ready(Some((ref k, _))) if !fb.matches_key(k) => {
                        let bound = k.clone();
                        skip_key.clear();
                        skip_key.extend_from_slice(&bound);
                        skip_active = true;
                        step = s.step_prev_merged_le_async(
                            self.binding.cf_id,
                            &self.prefix,
                            &bound,
                            false,
                            aio.as_ref(),
                            &mut probe,
                            &mut skip_key,
                            &mut skip_active,
                            &mut seen_metas,
                            &mut seen_blocks,
                        )?;
                    }
                    _ => break,
                }
            }
            Ok(step)
        });
        self.seen_metas = seen_metas;
        self.seen_blocks = seen_blocks;
        self.probe_buf = probe;
        self.async_skip_key = skip_key;
        match res {
            Ok(Ok(AsyncStep::Pending(req))) => {
                self.async_skip_active = skip_active;
                let io = req.io_completions();
                self.pending_read = Some(req);
                Ok(IOResult::IO(io))
            }
            Ok(Ok(AsyncStep::Ready(entry))) => {
                self.async_skip_active = false;
                self.set_current(entry);
                Ok(IOResult::Done(()))
            }
            Ok(Err(e)) | Err(e) => {
                self.async_skip_active = false;
                self.seen_metas.clear();
                self.seen_blocks.clear();
                Err(Box::new(e))
            }
        }
    }

    pub(super) fn step_count_async(&mut self, aio: &Arc<dyn AsyncSstIo>) -> IOResultOr<usize> {
        if let Some(io) = self.poll_pending_io()? {
            return Ok(IOResult::IO(io));
        }
        let cf_id = self.binding.cf_id;
        let is_interleaved = self.is_interleaved();
        let binding = &self.binding;
        let mut resume = std::mem::take(&mut self.lsm_resume_buf);
        let mut seen_metas = std::mem::take(&mut self.seen_metas);
        let mut seen_blocks = std::mem::take(&mut self.seen_blocks);
        let mut count = self.count_accum.take();
        let mut skip_key = std::mem::take(&mut self.async_skip_key);
        let mut skip_active = self.async_skip_active;
        let res = self.state.with_state_mut(|s| -> Result<_> {
            let cur_epoch = s.mutation_epoch;
            let acc = match count {
                Some((n, ep)) if ep == cur_epoch => (n, ep),
                _ => {
                    seen_metas.clear();
                    seen_blocks.clear();
                    resume.clear();
                    resume.extend_from_slice(&self.prefix);
                    skip_active = false;
                    let init = if is_interleaved {
                        0
                    } else {
                        s.count_overlay_prefix(cf_id, &self.prefix)
                    };
                    (init, cur_epoch)
                }
            };
            count = Some(acc);
            let (c_ref, _) = count.as_mut().expect("initialized above");
            if is_interleaved {
                loop {
                    let step = s.step_next_merged_ge_async(
                        cf_id,
                        &self.prefix,
                        &resume,
                        aio.as_ref(),
                        &mut skip_key,
                        &mut skip_active,
                        &mut seen_metas,
                        &mut seen_blocks,
                    )?;
                    match step {
                        AsyncStep::Pending(req) => return Ok(AsyncStep::Pending(req)),
                        AsyncStep::Ready(None) => return Ok(AsyncStep::Ready(*c_ref)),
                        AsyncStep::Ready(Some((k, _))) => {
                            if binding.matches_key(&k) {
                                *c_ref += 1;
                            }
                            resume.clear();
                            resume.extend_from_slice(&k);
                            resume.push(0x00);
                            skip_active = false;
                        }
                    }
                }
            } else {
                s.step_count_lsm_async(
                    cf_id,
                    &self.prefix,
                    aio.as_ref(),
                    &mut resume,
                    c_ref,
                    &mut seen_metas,
                    &mut seen_blocks,
                )
            }
        });
        self.lsm_resume_buf = resume;
        self.seen_metas = seen_metas;
        self.seen_blocks = seen_blocks;
        self.async_skip_key = skip_key;
        self.async_skip_active = matches!(res, Ok(Ok(AsyncStep::Pending(_)))) && skip_active;
        match res {
            Ok(Ok(AsyncStep::Pending(req))) => {
                self.count_accum = count;
                let io = req.io_completions();
                self.pending_read = Some(req);
                Ok(IOResult::IO(io))
            }
            Ok(Ok(AsyncStep::Ready(total))) => {
                self.count_accum = None;
                Ok(IOResult::Done(total))
            }
            Ok(Err(e)) | Err(e) => {
                self.count_accum = None;
                self.seen_metas.clear();
                self.seen_blocks.clear();
                Err(Box::new(e))
            }
        }
    }

    /// Walk forward up to `PREFETCH_BATCH` live merged entries `>= start_key`
    /// using a single `LsmCursor` on cache hits, yielding `IOResult::IO` only
    /// when no entry has been collected yet and an SST meta/block misses cache.
    pub(super) fn step_forward_batch_async(
        &mut self,
        start_key: &[u8],
        aio: &Arc<dyn AsyncSstIo>,
    ) -> IOResultOr<()> {
        let cf_id = self.binding.cf_id;
        let prefix = &self.prefix;
        let filter_binding = if self.is_interleaved() {
            Some(&self.binding)
        } else {
            None
        };
        let mut batch = std::mem::take(&mut self.batch_buf);
        let mut ov_resume = std::mem::take(&mut self.ov_resume_buf);
        let mut skip_key = std::mem::take(&mut self.async_skip_key);
        let mut skip_active = self.async_skip_active;
        let mut seen_metas = std::mem::take(&mut self.seen_metas);
        let mut seen_blocks = std::mem::take(&mut self.seen_blocks);
        batch.clear();
        ov_resume.clear();
        ov_resume.extend_from_slice(start_key);

        let res = self.state.with_state_mut(|s| -> Result<_> {
            let epoch = s.mutation_epoch;
            let overlay = &s.overlay;
            let cleared_prefixes = &s.cleared_prefixes;
            let mut lsm_done = overlay.is_cf_dropped(cf_id);
            let mut overlay_done = overlay.cf_map(cf_id).is_none();
            let mut pending_lsm: Option<(Vec<u8>, Vec<u8>)> = None;
            let mut need_seek = true;
            let mut lsm_cursor = s.lsm.cursor_cf(cf_id);

            'fill: while batch.len() < PREFETCH_BATCH {
                if !lsm_done && pending_lsm.is_none() {
                    loop {
                        let step = if need_seek {
                            need_seek = false;
                            let target = if skip_active {
                                skip_key.as_slice()
                            } else {
                                start_key
                            };
                            lsm_cursor.seek_ge(target)
                        } else {
                            lsm_cursor.next()
                        }
                        .map_err(|e| LimboError::InternalError(e.to_string()))?;

                        match step {
                            CursorStep::Ready(None) => {
                                skip_active = false;
                                lsm_done = true;
                                break;
                            }
                            CursorStep::Ready(Some((k, v))) => {
                                seen_metas.clear();
                                seen_blocks.clear();
                                if !k.starts_with(prefix) {
                                    skip_active = false;
                                    lsm_done = true;
                                    break;
                                }
                                if overlay.get(cf_id, &k).is_some()
                                    || is_masked_in_parts(overlay, cleared_prefixes, cf_id, &k)
                                    || filter_binding.is_some_and(|b| !b.matches_key(&k))
                                {
                                    skip_key.clear();
                                    skip_key.extend_from_slice(&k);
                                    skip_key.push(0x00);
                                    skip_active = true;
                                    continue;
                                }
                                skip_active = false;
                                pending_lsm = Some((k, v));
                                break;
                            }
                            CursorStep::NeedMeta {
                                sst_id,
                                chunk_id,
                                offset,
                                len,
                            } => {
                                if !batch.is_empty() {
                                    seen_metas.clear();
                                    seen_blocks.clear();
                                    skip_active = false;
                                    break 'fill;
                                }
                                record_async_miss(
                                    &mut seen_metas,
                                    &mut seen_blocks,
                                    SstReadKind::Meta,
                                    sst_id,
                                    offset,
                                    len,
                                )
                                .map_err(LimboError::InternalError)?;
                                return Ok(AsyncStep::Pending(aio.submit_read(
                                    SstReadKind::Meta,
                                    sst_id,
                                    chunk_id,
                                    offset,
                                    len,
                                )));
                            }
                            CursorStep::NeedBlock {
                                sst_id,
                                chunk_id,
                                offset,
                                len,
                            } => {
                                if !batch.is_empty() {
                                    seen_metas.clear();
                                    seen_blocks.clear();
                                    skip_active = false;
                                    break 'fill;
                                }
                                record_async_miss(
                                    &mut seen_metas,
                                    &mut seen_blocks,
                                    SstReadKind::Block,
                                    sst_id,
                                    offset,
                                    len,
                                )
                                .map_err(LimboError::InternalError)?;
                                return Ok(AsyncStep::Pending(aio.submit_read(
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

                let ov_next = if overlay_done {
                    None
                } else {
                    find_overlay_ge(overlay, cf_id, prefix, ov_resume.as_slice(), filter_binding)
                        .map(|(k, v)| (k.to_vec(), v.to_vec()))
                };
                if ov_next.is_none() {
                    overlay_done = true;
                }

                match (ov_next, pending_lsm.take()) {
                    (Some((ok, ov)), Some((lk, lv))) => {
                        if ok <= lk {
                            ov_resume.clear();
                            ov_resume.extend_from_slice(&ok);
                            ov_resume.push(0x00);
                            if ok < lk {
                                pending_lsm = Some((lk, lv));
                            }
                            batch.push((ok, ov));
                        } else {
                            batch.push((lk, lv));
                        }
                    }
                    (Some((ok, ov)), None) => {
                        ov_resume.clear();
                        ov_resume.extend_from_slice(&ok);
                        ov_resume.push(0x00);
                        batch.push((ok, ov));
                    }
                    (None, Some((lk, lv))) => {
                        batch.push((lk, lv));
                    }
                    (None, None) => break,
                }
            }

            Ok(AsyncStep::Ready(epoch))
        });

        self.seen_metas = seen_metas;
        self.seen_blocks = seen_blocks;
        self.ov_resume_buf = ov_resume;
        self.async_skip_key = skip_key;
        match res {
            Ok(Ok(AsyncStep::Pending(req))) => {
                batch.clear();
                self.batch_buf = batch;
                self.async_skip_active = skip_active;
                let io = req.io_completions();
                self.pending_read = Some(req);
                Ok(IOResult::IO(io))
            }
            Ok(Ok(AsyncStep::Ready(epoch))) => {
                self.async_skip_active = false;
                let mut iter = batch.drain(..);
                let first = iter.next();
                if first.is_some() {
                    self.prefetch.extend(&mut iter);
                    self.prefetch_dir = PrefetchDir::Forward;
                    self.prefetch_epoch = epoch;
                }
                drop(iter);
                batch.clear();
                self.batch_buf = batch;
                self.set_current(first);
                Ok(IOResult::Done(()))
            }
            Ok(Err(e)) | Err(e) => {
                batch.clear();
                self.batch_buf = batch;
                self.async_skip_active = false;
                self.seen_metas.clear();
                self.seen_blocks.clear();
                Err(Box::new(e))
            }
        }
    }

    /// Walk backward up to `PREFETCH_BATCH` live merged entries `< max_key`
    /// using a single `LsmCursor` on cache hits, yielding `IOResult::IO` only
    /// when no entry has been collected yet and an SST meta/block misses cache.
    pub(super) fn step_backward_batch_async(
        &mut self,
        max_key: &[u8],
        aio: &Arc<dyn AsyncSstIo>,
    ) -> IOResultOr<()> {
        let cf_id = self.binding.cf_id;
        let prefix = &self.prefix;
        let filter_binding = if self.is_interleaved() {
            Some(&self.binding)
        } else {
            None
        };
        let mut batch = std::mem::take(&mut self.batch_buf);
        let mut ov_resume = std::mem::take(&mut self.ov_resume_buf);
        let mut skip_key = std::mem::take(&mut self.async_skip_key);
        let mut skip_active = self.async_skip_active;
        let mut seen_metas = std::mem::take(&mut self.seen_metas);
        let mut seen_blocks = std::mem::take(&mut self.seen_blocks);
        batch.clear();
        ov_resume.clear();
        ov_resume.extend_from_slice(max_key);

        let res = self.state.with_state_mut(|s| -> Result<_> {
            let epoch = s.mutation_epoch;
            let overlay = &s.overlay;
            let cleared_prefixes = &s.cleared_prefixes;
            let mut lsm_done = overlay.is_cf_dropped(cf_id);
            let mut overlay_done = overlay.cf_map(cf_id).is_none();
            let mut pending_lsm: Option<(Vec<u8>, Vec<u8>)> = None;
            let mut need_seek = true;
            let mut lsm_cursor = s.lsm.cursor_cf(cf_id);

            'fill: while batch.len() < PREFETCH_BATCH {
                if !lsm_done && pending_lsm.is_none() {
                    loop {
                        let step = if need_seek {
                            need_seek = false;
                            let target = if skip_active {
                                skip_key.as_slice()
                            } else {
                                max_key
                            };
                            lsm_cursor.seek_lt(target)
                        } else {
                            lsm_cursor.prev()
                        }
                        .map_err(|e| LimboError::InternalError(e.to_string()))?;

                        match step {
                            CursorStep::Ready(None) => {
                                skip_active = false;
                                lsm_done = true;
                                break;
                            }
                            CursorStep::Ready(Some((k, v))) => {
                                seen_metas.clear();
                                seen_blocks.clear();
                                if !k.starts_with(prefix) {
                                    skip_active = false;
                                    lsm_done = true;
                                    break;
                                }
                                if overlay.get(cf_id, &k).is_some()
                                    || is_masked_in_parts(overlay, cleared_prefixes, cf_id, &k)
                                    || filter_binding.is_some_and(|b| !b.matches_key(&k))
                                {
                                    skip_key.clear();
                                    skip_key.extend_from_slice(&k);
                                    skip_active = true;
                                    continue;
                                }
                                skip_active = false;
                                pending_lsm = Some((k, v));
                                break;
                            }
                            CursorStep::NeedMeta {
                                sst_id,
                                chunk_id,
                                offset,
                                len,
                            } => {
                                if !batch.is_empty() {
                                    seen_metas.clear();
                                    seen_blocks.clear();
                                    skip_active = false;
                                    break 'fill;
                                }
                                record_async_miss(
                                    &mut seen_metas,
                                    &mut seen_blocks,
                                    SstReadKind::Meta,
                                    sst_id,
                                    offset,
                                    len,
                                )
                                .map_err(LimboError::InternalError)?;
                                return Ok(AsyncStep::Pending(aio.submit_read(
                                    SstReadKind::Meta,
                                    sst_id,
                                    chunk_id,
                                    offset,
                                    len,
                                )));
                            }
                            CursorStep::NeedBlock {
                                sst_id,
                                chunk_id,
                                offset,
                                len,
                            } => {
                                if !batch.is_empty() {
                                    seen_metas.clear();
                                    seen_blocks.clear();
                                    skip_active = false;
                                    break 'fill;
                                }
                                record_async_miss(
                                    &mut seen_metas,
                                    &mut seen_blocks,
                                    SstReadKind::Block,
                                    sst_id,
                                    offset,
                                    len,
                                )
                                .map_err(LimboError::InternalError)?;
                                return Ok(AsyncStep::Pending(aio.submit_read(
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

                let ov_prev = if overlay_done {
                    None
                } else {
                    find_overlay_le(overlay, cf_id, prefix, ov_resume.as_slice(), filter_binding)
                        .map(|(k, v)| (k.to_vec(), v.to_vec()))
                };
                if ov_prev.is_none() {
                    overlay_done = true;
                }

                match (ov_prev, pending_lsm.take()) {
                    (Some((ok, ov)), Some((lk, lv))) => {
                        if ok >= lk {
                            ov_resume.clear();
                            ov_resume.extend_from_slice(&ok);
                            if ok > lk {
                                pending_lsm = Some((lk, lv));
                            }
                            batch.push((ok, ov));
                        } else {
                            batch.push((lk, lv));
                        }
                    }
                    (Some((ok, ov)), None) => {
                        ov_resume.clear();
                        ov_resume.extend_from_slice(&ok);
                        batch.push((ok, ov));
                    }
                    (None, Some((lk, lv))) => {
                        batch.push((lk, lv));
                    }
                    (None, None) => break,
                }
            }

            Ok(AsyncStep::Ready(epoch))
        });

        self.seen_metas = seen_metas;
        self.seen_blocks = seen_blocks;
        self.ov_resume_buf = ov_resume;
        self.async_skip_key = skip_key;
        match res {
            Ok(Ok(AsyncStep::Pending(req))) => {
                batch.clear();
                self.batch_buf = batch;
                self.async_skip_active = skip_active;
                let io = req.io_completions();
                self.pending_read = Some(req);
                Ok(IOResult::IO(io))
            }
            Ok(Ok(AsyncStep::Ready(epoch))) => {
                self.async_skip_active = false;
                let mut iter = batch.drain(..);
                let first = iter.next();
                if first.is_some() {
                    self.prefetch.extend(&mut iter);
                    self.prefetch_dir = PrefetchDir::Backward;
                    self.prefetch_epoch = epoch;
                }
                drop(iter);
                batch.clear();
                self.batch_buf = batch;
                self.set_current(first);
                Ok(IOResult::Done(()))
            }
            Ok(Err(e)) | Err(e) => {
                batch.clear();
                self.batch_buf = batch;
                self.async_skip_active = false;
                self.seen_metas.clear();
                self.seen_blocks.clear();
                Err(Box::new(e))
            }
        }
    }

    pub(super) fn poll_pending_io(
        &mut self,
    ) -> Result<Option<turso_core::types::IOCompletions>> {
        let Some(ref pending) = self.pending_read else {
            return Ok(None);
        };
        if !pending.is_finished() {
            return Ok(Some(pending.io_completions()));
        }
        let finished = self.pending_read.take().expect("checked Some");
        match self
            .state
            .with_state_mut(|s| crate::store::apply_completed_read(&mut s.lsm, finished))
        {
            Ok(Ok(())) => Ok(None),
            Ok(Err(e)) => {
                self.seen_metas.clear();
                self.seen_blocks.clear();
                self.count_accum = None;
                self.async_skip_active = false;
                Err(LimboError::InternalError(e))
            }
            Err(e) => {
                self.seen_metas.clear();
                self.seen_blocks.clear();
                self.count_accum = None;
                self.async_skip_active = false;
                Err(e)
            }
        }
    }
}
